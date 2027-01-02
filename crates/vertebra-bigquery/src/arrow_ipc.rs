//! BigQuery Storage Read/Write shared-memory `VTBARROW` IPC writers, Arrow frame planners,
//! and pure-Rust [`BigQueryArrowStream`] streaming source.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{Schema, SchemaRef};
use bytes::Bytes;
use google_cloud_bigquery::model as bq_model;
use tokio::sync::mpsc;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::{
    ArrowFfiInput, decode_arrow_ipc_stream_guarded, ipc_panic_message, project_record_batch,
    read_ipc_meta_header, record_batch_logical_memory_size, resolve_column_indices,
    unpack_dictionary_batch, validate_ipc_record_batch,
};
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::arrow_shm::{
    ARROW_IPC_EOS_MARKER, IpcDataFrameKind, SHM_ARROW_MAGIC, ShmArrowFrameHeader,
    ShmArrowStreamWriter, parse_ipc_stream_frames,
};
use vertebra_db::gcp::gax_error_info;
use vertebra_db::{
    ArrowStreamSource, CancelHandle, CancelSignal, ChannelArrowStreamSource, TransportError,
    poll_channel_with_cancel, wrap_cancel_with_signal,
};

use crate::client::BigQueryError;
use crate::codec::BigQueryWriteMode;

/// Maximum Arrow payload size per `AppendRowsRequest` message (`9 MiB` safe bound under `10 MiB` limit).
pub const MAX_APPEND_ROWS_CHUNK_BYTES: usize = 9 * 1024 * 1024;

/// Conservative IPC framing headroom reserved when estimating batch splits before serialization.
pub const APPEND_ROWS_FRAME_HEADROOM_BYTES: usize = 64 * 1024;

/// Decode a BigQuery Storage Read `ArrowSchema.serialized_schema` encapsulated FlatBuffer
/// `Schema` message once via [`read_ipc_meta_header`] and [`arrow_ipc::convert::fb_to_schema`].
pub fn decode_storage_read_schema(serialized_schema: &[u8]) -> Result<SchemaRef, BigQueryError> {
    let raw = strip_trailing_eos(serialized_schema);
    if raw.is_empty() {
        return Err(BigQueryError::InvalidArgument(
            "BigQuery Storage Read ArrowSchema payload is empty".to_string(),
        ));
    }
    let (meta_start, meta_len) = read_ipc_meta_header(raw, 0).map_err(|e| {
        BigQueryError::InvalidArgument(format!(
            "invalid BigQuery Storage Read ArrowSchema header: {e}"
        ))
    })?;
    if meta_len == 0 {
        return Err(BigQueryError::InvalidArgument(
            "invalid BigQuery Storage Read ArrowSchema: unexpected end-of-stream marker"
                .to_string(),
        ));
    }
    let meta_end = meta_start + meta_len;
    let message = arrow_ipc::root_as_message(&raw[meta_start..meta_end]).map_err(|e| {
        BigQueryError::InvalidArgument(format!(
            "invalid BigQuery Storage Read ArrowSchema message: {e:?}"
        ))
    })?;
    if message.header_type() != arrow_ipc::MessageHeader::Schema {
        return Err(BigQueryError::InvalidArgument(format!(
            "expected Arrow IPC Schema message in ReadSession.arrow_schema, got {:?}",
            message.header_type()
        )));
    }
    let fb_schema = message.header_as_schema().ok_or_else(|| {
        BigQueryError::InvalidArgument(
            "missing Schema table in ReadSession.arrow_schema message".to_string(),
        )
    })?;
    match catch_unwind(AssertUnwindSafe(|| {
        arrow_ipc::convert::try_fb_to_schema(fb_schema)
    })) {
        Ok(Ok(schema)) => Ok(Arc::new(schema)),
        Ok(Err(err)) => Err(BigQueryError::InvalidArgument(format!(
            "invalid BigQuery Storage Read ArrowSchema: {err}"
        ))),
        Err(payload) => Err(BigQueryError::InvalidArgument(format!(
            "BigQuery Storage Read ArrowSchema decoder panicked: {}",
            ipc_panic_message(payload.as_ref())
        ))),
    }
}

/// Decode a single BigQuery Storage Read `ArrowRecordBatch.serialized_record_batch` encapsulated
/// IPC frame directly against a pre-decoded [`SchemaRef`] without re-instantiating `StreamReader`.
///
/// Validates `RecordBatch` (and any preceding `DictionaryBatch`) headers, buffer bounds, and
/// `BodyCompression` (`LZ4_FRAME` / `ZSTD`) via [`validate_ipc_record_batch`] before calling
/// [`arrow_ipc::reader::read_record_batch`] under `catch_unwind`.
pub fn decode_storage_read_record_batch(
    schema: &SchemaRef,
    batch_bytes: &[u8],
) -> Result<RecordBatch, BigQueryError> {
    let raw = strip_trailing_eos(batch_bytes);
    if raw.is_empty() {
        return Err(BigQueryError::InvalidArgument(
            "BigQuery Storage Read ArrowRecordBatch payload is empty".to_string(),
        ));
    }
    let mut pos = 0usize;
    let mut dictionaries: HashMap<i64, ArrayRef> = HashMap::new();
    while pos < raw.len() {
        let (meta_start, meta_len) = read_ipc_meta_header(raw, pos).map_err(|e| {
            BigQueryError::InvalidArgument(format!(
                "invalid BigQuery Storage Read ArrowRecordBatch header: {e}"
            ))
        })?;
        if meta_len == 0 {
            break;
        }
        let meta_end = meta_start + meta_len;
        let message = arrow_ipc::root_as_message(&raw[meta_start..meta_end]).map_err(|e| {
            BigQueryError::InvalidArgument(format!(
                "invalid BigQuery Storage Read ArrowRecordBatch message: {e:?}"
            ))
        })?;
        let body_len = usize::try_from(message.bodyLength()).map_err(|_| {
            BigQueryError::InvalidArgument(format!(
                "corrupt BigQuery Arrow IPC frame: negative body length {}",
                message.bodyLength()
            ))
        })?;
        if raw.len() - meta_end < body_len {
            return Err(BigQueryError::InvalidArgument(
                "corrupt BigQuery Arrow IPC frame: truncated message body".to_string(),
            ));
        }
        let body_slice = &raw[meta_end..meta_end + body_len];
        let version = message.version();
        match message.header_type() {
            arrow_ipc::MessageHeader::DictionaryBatch => {
                let dict = message.header_as_dictionary_batch().ok_or_else(|| {
                    BigQueryError::InvalidArgument(
                        "missing DictionaryBatch header in BigQuery Arrow IPC frame".to_string(),
                    )
                })?;
                if let Some(batch) = dict.data() {
                    validate_ipc_record_batch(&batch, body_len)
                        .map_err(BigQueryError::InvalidArgument)?;
                }
                let body = Buffer::from_slice_ref(body_slice);
                match catch_unwind(AssertUnwindSafe(|| {
                    arrow_ipc::reader::read_dictionary(
                        &body,
                        dict,
                        schema.as_ref(),
                        &mut dictionaries,
                        &version,
                    )
                })) {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        return Err(BigQueryError::InvalidArgument(format!(
                            "failed to decode BigQuery Arrow DictionaryBatch: {err}"
                        )));
                    }
                    Err(payload) => {
                        return Err(BigQueryError::InvalidArgument(format!(
                            "BigQuery Arrow DictionaryBatch decoder panicked: {}",
                            ipc_panic_message(payload.as_ref())
                        )));
                    }
                }
                pos = meta_end + body_len;
            }
            arrow_ipc::MessageHeader::RecordBatch => {
                let fb_batch = message.header_as_record_batch().ok_or_else(|| {
                    BigQueryError::InvalidArgument(
                        "missing RecordBatch header in BigQuery Arrow IPC frame".to_string(),
                    )
                })?;
                validate_ipc_record_batch(&fb_batch, body_len)
                    .map_err(BigQueryError::InvalidArgument)?;
                let body = Buffer::from_slice_ref(body_slice);
                let schema_clone = Arc::clone(schema);
                return match catch_unwind(AssertUnwindSafe(|| {
                    arrow_ipc::reader::read_record_batch(
                        &body,
                        fb_batch,
                        schema_clone,
                        &dictionaries,
                        None,
                        &version,
                    )
                })) {
                    Ok(Ok(batch)) => Ok(batch),
                    Ok(Err(err)) => Err(BigQueryError::InvalidArgument(format!(
                        "failed to decode BigQuery Arrow RecordBatch: {err}"
                    ))),
                    Err(payload) => Err(BigQueryError::InvalidArgument(format!(
                        "BigQuery Arrow RecordBatch decoder panicked: {}",
                        ipc_panic_message(payload.as_ref())
                    ))),
                };
            }
            other => {
                return Err(BigQueryError::InvalidArgument(format!(
                    "expected Arrow IPC RecordBatch message in BigQuery ReadRows frame, got {other:?}"
                )));
            }
        }
    }
    Err(BigQueryError::InvalidArgument(
        "BigQuery Storage Read frame contained no RecordBatch message".to_string(),
    ))
}

/// Strip an optional `VTBARROW` shared-memory frame header zero-copy from `stream`.
pub fn strip_vtbarrow_frame(stream: Bytes) -> Result<Bytes, BigQueryError> {
    if !stream.starts_with(SHM_ARROW_MAGIC) {
        return Ok(stream);
    }
    let header = ShmArrowFrameHeader::from_slice(&stream).map_err(|e| {
        BigQueryError::InvalidArgument(format!("invalid VTBARROW frame header: {e}"))
    })?;
    let payload_len = usize::try_from(header.byte_len).map_err(|_| {
        BigQueryError::InvalidArgument("VTBARROW frame length overflows usize".to_string())
    })?;
    let end = ShmArrowFrameHeader::SIZE
        .checked_add(payload_len)
        .filter(|&n| n <= stream.len())
        .ok_or_else(|| {
            BigQueryError::InvalidArgument(format!(
                "truncated VTBARROW frame: declared {payload_len} bytes, buffer has {}",
                stream.len().saturating_sub(ShmArrowFrameHeader::SIZE)
            ))
        })?;
    Ok(stream.slice(ShmArrowFrameHeader::SIZE..end))
}

const BIGQUERY_SHM_PREFIX: &str = "/vtb-bq";
const BIGQUERY_SHM_SEP: char = '-';

#[allow(
    deprecated,
    reason = "google-cloud-bigquery ArrowRecordBatch::set_row_count is deprecated upstream while still required by the wire schema"
)]
pub(crate) fn build_arrow_record_batch(req: &ArrowAppendRequest) -> bq_model::ArrowRecordBatch {
    bq_model::ArrowRecordBatch::new()
        .set_serialized_record_batch(req.record_batch.clone())
        .set_row_count(req.row_count)
}

fn align8(len: usize) -> Result<usize, BigQueryError> {
    len.checked_add(7)
        .map(|n| n & !7)
        .ok_or_else(|| BigQueryError::Shm("SHM Arrow frame size overflow".to_string()))
}

pub(crate) fn write_read_rows_batches_to_shm(
    schema_bytes: &[u8],
    mut results_by_stream: Vec<(usize, Vec<(Bytes, usize)>)>,
) -> Result<(String, usize, usize, Arc<ShmRegion>), BigQueryError> {
    let shm_name = next_shm_name(BIGQUERY_SHM_PREFIX, BIGQUERY_SHM_SEP);
    let mut initial_capacity = ShmArrowFrameHeader::SIZE
        .checked_add(align8(schema_bytes.len())?)
        .and_then(|n| n.checked_add(ARROW_IPC_EOS_MARKER.len()))
        .ok_or_else(|| BigQueryError::Shm("SHM Arrow stream capacity overflow".to_string()))?;
    for (_, batches) in &results_by_stream {
        for (batch_bytes, _) in batches {
            initial_capacity = initial_capacity
                .checked_add(align8(batch_bytes.len())?)
                .ok_or_else(|| {
                    BigQueryError::Shm("SHM Arrow stream capacity overflow".to_string())
                })?;
        }
    }
    let mut writer = ShmArrowStreamWriter::create(&shm_name, initial_capacity, schema_bytes)
        .map_err(BigQueryError::Shm)?;

    results_by_stream.sort_by_key(|(idx, _)| *idx);
    for (_, batches) in results_by_stream {
        for (batch_bytes, batch_rows) in batches {
            writer
                .append_raw_stream_chunk(&batch_bytes, batch_rows)
                .map_err(BigQueryError::Shm)?;
        }
    }

    let total_rows = writer.row_count();
    let (final_shm_name, byte_len, region) =
        writer.finish_unregistered().map_err(BigQueryError::Shm)?;
    Ok((final_shm_name, byte_len, total_rows, region))
}

/// One `AppendRowsRequest` worth of Arrow data: a single encapsulated record-batch message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArrowAppendRequest {
    pub record_batch: Bytes,
    pub row_count: i64,
    pub offset: Option<i64>,
}

/// Ordered Storage Write requests derived from one Arrow IPC stream.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ArrowAppendPlan {
    pub schema: Bytes,
    pub requests: Vec<ArrowAppendRequest>,
}

impl ArrowAppendPlan {
    /// Parse an Arrow IPC stream slice into its schema message and one [`ArrowAppendRequest`] per record batch.
    pub fn build(stream: &[u8], mode: BigQueryWriteMode) -> Result<Self, BigQueryError> {
        if stream.is_empty() {
            return Ok(Self::default());
        }
        Self::build_bytes(Bytes::copy_from_slice(stream), mode)
    }

    /// Parse an owned [`Bytes`] Arrow IPC stream into zero-copy sliced schema and record-batch frames.
    pub fn build_bytes(stream: Bytes, mode: BigQueryWriteMode) -> Result<Self, BigQueryError> {
        if stream.is_empty() {
            return Ok(Self::default());
        }

        let parsed =
            parse_ipc_stream_frames(stream.as_ref()).map_err(BigQueryError::InvalidArgument)?;
        let schema = stream.slice(parsed.schema_range);
        let mut requests = Vec::with_capacity(parsed.data_frames.len());
        let mut running_rows = 0i64;

        for frame in parsed.data_frames {
            match frame.kind {
                IpcDataFrameKind::DictionaryBatch => {
                    return Err(BigQueryError::InvalidArgument(
                        "dictionary-encoded Arrow columns are not supported by AppendRows; cast dictionary columns to their value type before appending".to_string(),
                    ));
                }
                IpcDataFrameKind::RecordBatch { rows } => {
                    if rows == 0 {
                        continue;
                    }
                    let frame_bytes = stream.slice(frame.range);
                    let index = requests.len();
                    let len = frame_bytes.len();
                    if len > MAX_APPEND_ROWS_CHUNK_BYTES {
                        return Err(BigQueryError::InvalidArgument(format!(
                            "Arrow record batch {index} is {len} bytes; AppendRows accepts at most {MAX_APPEND_ROWS_CHUNK_BYTES} bytes per request; split the batch"
                        )));
                    }
                    let row_count = i64::try_from(rows).map_err(|_| {
                        BigQueryError::InvalidArgument(
                            "RecordBatch row count overflows i64".to_string(),
                        )
                    })?;
                    let offset = match mode {
                        BigQueryWriteMode::Default => None,
                        BigQueryWriteMode::Committed
                        | BigQueryWriteMode::Pending
                        | BigQueryWriteMode::Buffered => Some(running_rows),
                    };
                    running_rows += row_count;
                    requests.push(ArrowAppendRequest {
                        record_batch: frame_bytes,
                        row_count,
                        offset,
                    });
                }
            }
        }

        Ok(Self { schema, requests })
    }

    /// Decode an Arrow IPC (or `VTBARROW`-framed) byte slice with column projection and dictionary
    /// unpacking into an [`ArrowAppendPlan`].
    pub fn build_from_ipc_with_columns(
        stream: Bytes,
        columns: Option<&[String]>,
        mode: BigQueryWriteMode,
    ) -> Result<Self, BigQueryError> {
        let stripped = strip_vtbarrow_frame(stream)?;
        if stripped.is_empty() {
            return Ok(Self::default());
        }
        if columns.is_none() {
            return Self::build_bytes(stripped, mode);
        }
        let (schema, batches, _) = decode_arrow_ipc_stream_guarded(stripped.as_ref(), None)
            .map_err(|e| {
                BigQueryError::InvalidArgument(format!("failed to decode Arrow IPC stream: {e}"))
            })?;
        Self::build_from_ffi(ArrowFfiInput::from_batches(schema, batches), columns, mode)
    }

    /// Stream record batches from an [`ArrowFfiInput`] directly into [`ArrowAppendPlan`] frames,
    /// projecting `columns`, unpacking dictionary columns, and splitting oversized batches under
    /// [`MAX_APPEND_ROWS_CHUNK_BYTES`] using logical memory sizing.
    pub fn build_from_ffi(
        input: ArrowFfiInput,
        columns: Option<&[String]>,
        mode: BigQueryWriteMode,
    ) -> Result<Self, BigQueryError> {
        let safe_limit =
            MAX_APPEND_ROWS_CHUNK_BYTES.saturating_sub(APPEND_ROWS_FRAME_HEADROOM_BYTES);
        let mut col_indices: Option<Vec<usize>> = None;
        let mut writer: Option<StreamWriter<Vec<u8>>> = None;
        let mut schema_bytes: Option<Bytes> = None;
        let mut requests = Vec::new();
        let mut running_rows = 0i64;

        for batch_res in input {
            let raw_batch = batch_res.map_err(|e| {
                BigQueryError::InvalidArgument(format!("Arrow C Data Interface stream error: {e}"))
            })?;
            if col_indices.is_none()
                && let Some(cols) = columns
            {
                let (_names, indices) = resolve_column_indices(raw_batch.schema_ref(), Some(cols))
                    .map_err(BigQueryError::InvalidArgument)?;
                col_indices = Some(indices);
            }
            if raw_batch.num_rows() == 0 {
                continue;
            }
            let projected = match col_indices.as_deref() {
                Some(indices) => project_record_batch(&raw_batch, indices)
                    .map_err(|e| BigQueryError::InvalidArgument(e.to_string()))?,
                None => raw_batch,
            };
            let batch = unpack_dictionary_batch(&projected)
                .map_err(|e| BigQueryError::InvalidArgument(e.to_string()))?;

            if writer.is_none() {
                let mut sw =
                    StreamWriter::try_new(Vec::new(), batch.schema_ref()).map_err(|e| {
                        BigQueryError::InvalidArgument(format!(
                            "failed to encode Arrow schema for AppendRows: {e}"
                        ))
                    })?;
                schema_bytes = Some(Bytes::from(std::mem::take(sw.get_mut())));
                writer = Some(sw);
            }
            let sw = writer.as_mut().expect("writer initialized above");

            let num_rows = batch.num_rows();
            let logical_bytes =
                record_batch_logical_memory_size(&batch).map_err(BigQueryError::InvalidArgument)?;
            let default_step = if num_rows > 1 && logical_bytes > safe_limit {
                (num_rows.saturating_mul(safe_limit) / logical_bytes.max(1)).max(1)
            } else {
                num_rows
            };

            let mut offset = 0usize;
            while offset < num_rows {
                let mut step = default_step.min(num_rows - offset);
                loop {
                    let slice = if offset == 0 && step == num_rows {
                        batch.clone()
                    } else {
                        batch.slice(offset, step)
                    };
                    sw.get_mut().clear();
                    sw.write(&slice).map_err(|e| {
                        BigQueryError::InvalidArgument(format!(
                            "failed to serialize Arrow record batch for AppendRows: {e}"
                        ))
                    })?;
                    let msg_bytes = std::mem::take(sw.get_mut());
                    if msg_bytes.len() > MAX_APPEND_ROWS_CHUNK_BYTES {
                        if step > 1 {
                            step = (step / 2).max(1);
                            continue;
                        }
                        let index = requests.len();
                        let len = msg_bytes.len();
                        return Err(BigQueryError::InvalidArgument(format!(
                            "Arrow record batch {index} is {len} bytes; AppendRows accepts at most {MAX_APPEND_ROWS_CHUNK_BYTES} bytes per request; split the batch"
                        )));
                    }
                    let req_offset = match mode {
                        BigQueryWriteMode::Default => None,
                        BigQueryWriteMode::Committed
                        | BigQueryWriteMode::Pending
                        | BigQueryWriteMode::Buffered => Some(running_rows),
                    };
                    let rows_i64 = step as i64;
                    running_rows += rows_i64;
                    requests.push(ArrowAppendRequest {
                        record_batch: Bytes::from(msg_bytes),
                        row_count: rows_i64,
                        offset: req_offset,
                    });
                    offset += step;
                    break;
                }
            }
        }

        let Some(schema) = schema_bytes else {
            return Ok(Self::default());
        };
        Ok(Self { schema, requests })
    }

    /// Return the total number of rows across all planned record-batch requests.
    pub fn total_rows(&self) -> i64 {
        self.requests.iter().map(|r| r.row_count).sum()
    }

    /// Verify that `AppendRows` returned one response per request with matching offsets.
    pub fn verify_responses(&self, offsets: &[Option<i64>]) -> Result<u64, BigQueryError> {
        let got = offsets.len();
        let expected = self.requests.len();
        if got != expected {
            return Err(BigQueryError::AppendVerification(format!(
                "AppendRows returned {got} responses for {expected} requests"
            )));
        }
        for (i, (req, got_off)) in self.requests.iter().zip(offsets.iter()).enumerate() {
            if let Some(expected_off) = req.offset
                && *got_off != Some(expected_off)
            {
                return Err(BigQueryError::AppendVerification(format!(
                    "AppendRows response {i} reported offset {got_off:?}; expected {expected_off}"
                )));
            }
        }
        Ok(self.total_rows().max(0) as u64)
    }
}

/// Convert a [`BigQueryError`] into an engine-neutral [`TransportError`].
pub fn bigquery_error_to_transport(err: BigQueryError) -> TransportError {
    match err {
        BigQueryError::Api {
            status,
            message,
            canonical_status,
            ..
        } => {
            if status == 499
                || canonical_status
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case("CANCELLED"))
            {
                return TransportError::Cancelled;
            }
            if status == 504
                || canonical_status
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case("DEADLINE_EXCEEDED"))
            {
                return TransportError::Io(io::Error::new(io::ErrorKind::TimedOut, message));
            }
            if status == 400
                || canonical_status
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case("INVALID_ARGUMENT"))
            {
                return TransportError::InvalidConfig(message);
            }
            TransportError::Io(io::Error::other(format!(
                "BigQuery API error (HTTP {status}): {message}"
            )))
        }
        BigQueryError::Client(gax_err) => {
            let info = gax_error_info(&gax_err);
            match info.code {
                1 => TransportError::Cancelled,
                3 => TransportError::InvalidConfig(info.message),
                4 => TransportError::Io(io::Error::new(io::ErrorKind::TimedOut, info.message)),
                14 => {
                    TransportError::Io(io::Error::new(io::ErrorKind::ConnectionReset, info.message))
                }
                _ => TransportError::Io(io::Error::other(info.message)),
            }
        }
        BigQueryError::InvalidArgument(msg) => {
            if msg == "BigQuery client is closed" {
                TransportError::Closed
            } else {
                TransportError::InvalidConfig(msg)
            }
        }
        BigQueryError::RowErrors(rows) => TransportError::InvalidConfig(format!(
            "BigQuery Storage Write rejected {} row(s)",
            rows.len()
        )),
        BigQueryError::Auth(msg)
        | BigQueryError::Http(msg)
        | BigQueryError::Shm(msg)
        | BigQueryError::AppendVerification(msg) => TransportError::Io(io::Error::other(msg)),
    }
}

fn strip_trailing_eos(bytes: &[u8]) -> &[u8] {
    if bytes.len() >= ARROW_IPC_EOS_MARKER.len()
        && bytes[bytes.len() - ARROW_IPC_EOS_MARKER.len()..] == ARROW_IPC_EOS_MARKER
    {
        &bytes[..bytes.len() - ARROW_IPC_EOS_MARKER.len()]
    } else {
        bytes
    }
}

fn pad_frame_to_8(bytes: &[u8]) -> Result<Vec<u8>, TransportError> {
    let padded_len = bytes.len().checked_add(7).map(|n| n & !7).ok_or_else(|| {
        TransportError::InvalidConfig("Arrow IPC frame size overflow".to_string())
    })?;
    let mut out = Vec::with_capacity(padded_len);
    out.extend_from_slice(bytes);
    out.resize(padded_len, 0);
    Ok(out)
}

fn encode_schema_frame(schema: &Schema) -> Result<Vec<u8>, TransportError> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema).map_err(|err| {
        TransportError::InvalidConfig(format!("failed to encode BigQuery Arrow schema: {err}"))
    })?;
    let frame = std::mem::take(writer.get_mut());
    pad_frame_to_8(strip_trailing_eos(&frame))
}

fn decode_bigquery_schema_frame(
    schema_bytes: Bytes,
) -> Result<(SchemaRef, Vec<u8>), TransportError> {
    let stripped = strip_vtbarrow_frame(schema_bytes).map_err(bigquery_error_to_transport)?;
    let raw = strip_trailing_eos(&stripped);
    if raw.is_empty() {
        return Err(TransportError::InvalidConfig(
            "BigQuery Arrow schema payload must not be empty".to_string(),
        ));
    }
    let schema_frame = pad_frame_to_8(raw)?;
    let mut probe = Vec::with_capacity(schema_frame.len() + ARROW_IPC_EOS_MARKER.len());
    probe.extend_from_slice(&schema_frame);
    probe.extend_from_slice(&ARROW_IPC_EOS_MARKER);
    let (schema, _, _) =
        decode_arrow_ipc_stream_guarded(&probe, None).map_err(TransportError::InvalidConfig)?;
    Ok((schema, schema_frame))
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

fn chunk_starts_with_schema(bytes: &[u8]) -> Result<bool, TransportError> {
    let (meta_start, meta_len) =
        read_ipc_meta_header(bytes, 0).map_err(TransportError::InvalidConfig)?;
    if meta_len == 0 {
        return Ok(false);
    }
    let msg = arrow_ipc::root_as_message(&bytes[meta_start..meta_start + meta_len])
        .map_err(|e| TransportError::InvalidConfig(format!("invalid Arrow IPC header: {e:?}")))?;
    Ok(msg.header_type() == arrow_ipc::MessageHeader::Schema)
}

enum BigQueryArrowStreamInner {
    Channel(ChannelArrowStreamSource),
    RawIpc {
        schema_frame: Vec<u8>,
        chunks: VecDeque<Bytes>,
        pending: VecDeque<RecordBatch>,
    },
}

/// Pure-Rust [`ArrowStreamSource`] for Google Cloud BigQuery Storage Read batches and Arrow IPC
/// streams, paired with an optional out-of-band [`CancelHandle`].
pub struct BigQueryArrowStream {
    schema: SchemaRef,
    inner: BigQueryArrowStreamInner,
    cancel_signal: Arc<CancelSignal>,
    cancel: Option<Arc<dyn CancelHandle>>,
    exhausted: bool,
}

const _: fn() = || {
    fn assert_stream<T: ArrowStreamSource + Send + Unpin>() {}
    assert_stream::<BigQueryArrowStream>();
};

impl BigQueryArrowStream {
    /// Wrap a bounded [`mpsc::Receiver`] carrying decoded [`RecordBatch`] values (the streaming
    /// seam populated by BigQuery Storage Read workers).
    #[must_use]
    pub fn from_channel(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let cancel_signal = Arc::new(CancelSignal::new());
        let wrapped = wrap_cancel_with_signal(&cancel_signal, cancel);
        Self {
            schema: Arc::clone(&schema),
            inner: BigQueryArrowStreamInner::Channel(ChannelArrowStreamSource::new(
                schema, rx, None,
            )),
            cancel_signal,
            cancel: wrapped,
            exhausted: false,
        }
    }

    /// Construct a lazy streaming decoder from a Storage Read `serialized_schema` frame and raw
    /// `serialized_record_batch` (or complete IPC / `VTBARROW`) chunks.
    pub fn from_storage_read_chunks(
        schema_bytes: Bytes,
        chunks: impl IntoIterator<Item = Bytes>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, TransportError> {
        let (schema, schema_frame) = decode_bigquery_schema_frame(schema_bytes)?;
        let cancel_signal = Arc::new(CancelSignal::new());
        let wrapped = wrap_cancel_with_signal(&cancel_signal, cancel);
        Ok(Self {
            schema,
            inner: BigQueryArrowStreamInner::RawIpc {
                schema_frame,
                chunks: chunks.into_iter().collect(),
                pending: VecDeque::new(),
            },
            cancel_signal,
            cancel: wrapped,
            exhausted: false,
        })
    }

    /// Construct a lazy streaming decoder from one or more complete Arrow IPC (or `VTBARROW`)
    /// chunks, preserving `fallback_schema` when all chunks are empty.
    pub fn from_ipc_chunks(
        chunks: impl IntoIterator<Item = Bytes>,
        fallback_schema: Option<SchemaRef>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, TransportError> {
        let queue: VecDeque<Bytes> = chunks.into_iter().collect();
        let (schema, schema_frame) = if let Some(schema) = fallback_schema {
            let frame = encode_schema_frame(schema.as_ref())?;
            (schema, frame)
        } else {
            let first = queue
                .iter()
                .find(|c| !c.is_empty())
                .cloned()
                .ok_or_else(|| {
                    TransportError::InvalidConfig(
                        "BigQueryArrowStream requires a schema when no IPC chunks are provided"
                            .to_string(),
                    )
                })?;
            let stripped = strip_vtbarrow_frame(first).map_err(bigquery_error_to_transport)?;
            let parsed =
                parse_ipc_stream_frames(&stripped).map_err(TransportError::InvalidConfig)?;
            decode_bigquery_schema_frame(stripped.slice(parsed.schema_range))?
        };
        let cancel_signal = Arc::new(CancelSignal::new());
        let wrapped = wrap_cancel_with_signal(&cancel_signal, cancel);
        Ok(Self {
            schema,
            inner: BigQueryArrowStreamInner::RawIpc {
                schema_frame,
                chunks: queue,
                pending: VecDeque::new(),
            },
            cancel_signal,
            cancel: wrapped,
            exhausted: false,
        })
    }

    /// Attach or replace the out-of-band [`CancelHandle`] paired with this stream.
    #[must_use]
    pub fn with_cancel(mut self, cancel: Arc<dyn CancelHandle>) -> Self {
        self.cancel = wrap_cancel_with_signal(&self.cancel_signal, Some(cancel));
        self
    }

    fn decode_raw_chunk(
        schema: &Schema,
        schema_frame: &[u8],
        chunk: Bytes,
    ) -> Result<Vec<RecordBatch>, TransportError> {
        let stripped = strip_vtbarrow_frame(chunk).map_err(bigquery_error_to_transport)?;
        let raw = strip_trailing_eos(&stripped);
        if raw.is_empty() {
            return Ok(Vec::new());
        }
        if chunk_starts_with_schema(raw)? {
            let (chunk_schema, batches, _) = decode_arrow_ipc_stream_guarded(raw, None)
                .map_err(TransportError::InvalidConfig)?;
            if !schemas_compatible(schema, chunk_schema.as_ref()) {
                return Err(TransportError::InvalidConfig(format!(
                    "BigQuery Arrow IPC chunk schema mismatch: expected {} field(s), got {} field(s)",
                    schema.fields().len(),
                    chunk_schema.fields().len()
                )));
            }
            return Ok(batches);
        }

        let padded_chunk = pad_frame_to_8(raw)?;
        let mut combined = Vec::with_capacity(
            schema_frame
                .len()
                .saturating_add(padded_chunk.len())
                .saturating_add(ARROW_IPC_EOS_MARKER.len()),
        );
        combined.extend_from_slice(schema_frame);
        combined.extend_from_slice(&padded_chunk);
        combined.extend_from_slice(&ARROW_IPC_EOS_MARKER);
        let (_, batches, _) = decode_arrow_ipc_stream_guarded(&combined, None)
            .map_err(TransportError::InvalidConfig)?;
        Ok(batches)
    }
}

impl ArrowStreamSource for BigQueryArrowStream {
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
        if this.cancel_signal.is_cancelled() {
            this.exhausted = true;
            return Poll::Ready(Some(Err(TransportError::Cancelled)));
        }

        match &mut this.inner {
            BigQueryArrowStreamInner::Channel(channel) => {
                poll_channel_with_cancel(channel, &this.cancel_signal, &mut this.exhausted, cx)
            }
            BigQueryArrowStreamInner::RawIpc {
                schema_frame,
                chunks,
                pending,
            } => loop {
                if let Some(batch) = pending.pop_front() {
                    return Poll::Ready(Some(Ok(batch)));
                }
                let Some(chunk) = chunks.pop_front() else {
                    this.exhausted = true;
                    return Poll::Ready(None);
                };
                match Self::decode_raw_chunk(this.schema.as_ref(), schema_frame, chunk) {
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
    use std::io::Cursor;
    use std::sync::atomic::{AtomicBool, Ordering};

    use arrow_array::{Array, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray};
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::{DataType, Field, Schema};
    use vertebra_db::BoxFuture;
    use vertebra_db::arrow_shm::ARROW_IPC_EOS_MARKER;

    use super::*;

    #[test]
    fn arrow_append_plan_empty_and_truncated_headers() {
        let empty = ArrowAppendPlan::build(&[], BigQueryWriteMode::Default).expect("empty plan");
        assert!(empty.requests.is_empty());
        assert_eq!(empty.total_rows(), 0);

        let err = ArrowAppendPlan::build(&[0xFF, 0xFF, 0xFF], BigQueryWriteMode::Default)
            .expect_err("truncated header must fail");
        assert!(matches!(err, BigQueryError::InvalidArgument(_)));
    }

    #[test]
    fn arrow_append_plan_build_from_ffi_projects_and_unpacks_dictionaries() {
        let dict_keys = Int32Array::from(vec![Some(0), Some(1), None, Some(0)]);
        let dict_vals = Arc::new(StringArray::from(vec!["alpha", "beta"]));
        let dict_col = Arc::new(DictionaryArray::try_new(dict_keys, dict_vals).expect("dict"));
        let id_col = Arc::new(Int64Array::from(vec![10, 20, 30, 40]));
        let extra_col = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "label",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new("unused", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![id_col, dict_col, extra_col]).expect("batch");
        let plan = ArrowAppendPlan::build_from_ffi(
            ArrowFfiInput::from_batch(batch),
            Some(&["label".to_string(), "id".to_string()]),
            BigQueryWriteMode::Committed,
        )
        .expect("ffi append plan");

        assert_eq!(plan.requests.len(), 1);
        assert_eq!(plan.total_rows(), 4);
        assert_eq!(plan.requests[0].offset, Some(0));

        let mut combined = Vec::new();
        combined.extend_from_slice(&plan.schema);
        combined.extend_from_slice(&plan.requests[0].record_batch);
        combined.extend_from_slice(&ARROW_IPC_EOS_MARKER);

        let reparsed =
            ArrowAppendPlan::build(&combined, BigQueryWriteMode::Committed).expect("reparse");
        assert_eq!(reparsed.total_rows(), 4);

        let mut reader = StreamReader::try_new(Cursor::new(combined), None).expect("reader");
        let decoded = reader.next().expect("batch").expect("ok");
        assert_eq!(decoded.num_columns(), 2);
        assert_eq!(decoded.schema().field(0).name(), "label");
        assert_eq!(decoded.schema().field(0).data_type(), &DataType::Utf8);
        assert_eq!(decoded.schema().field(1).name(), "id");
        let labels = decoded
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");
        assert_eq!(labels.value(0), "alpha");
        assert_eq!(labels.value(1), "beta");
        assert!(labels.is_null(2));
        assert_eq!(labels.value(3), "alpha");
    }

    #[test]
    fn arrow_append_plan_skips_zero_row_ipc_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let empty_batch = RecordBatch::new_empty(Arc::clone(&schema));
        let mut only_empty = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut only_empty, &schema).expect("writer");
            writer.write(&empty_batch).expect("write empty");
            writer.finish().expect("finish");
        }
        let empty_plan =
            ArrowAppendPlan::build(&only_empty, BigQueryWriteMode::Committed).expect("plan");
        assert!(empty_plan.requests.is_empty());
        assert_eq!(empty_plan.total_rows(), 0);

        let two_rows = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .expect("two rows");
        let three_rows = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![3, 4, 5]))],
        )
        .expect("three rows");
        let mut mixed = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut mixed, &schema).expect("writer");
            writer.write(&empty_batch).expect("write empty 1");
            writer.write(&two_rows).expect("write two");
            writer.write(&empty_batch).expect("write empty 2");
            writer.write(&three_rows).expect("write three");
            writer.finish().expect("finish");
        }
        let mixed_plan =
            ArrowAppendPlan::build(&mixed, BigQueryWriteMode::Committed).expect("mixed plan");
        assert_eq!(mixed_plan.requests.len(), 2);
        assert_eq!(mixed_plan.requests[0].row_count, 2);
        assert_eq!(mixed_plan.requests[0].offset, Some(0));
        assert_eq!(mixed_plan.requests[1].row_count, 3);
        assert_eq!(mixed_plan.requests[1].offset, Some(2));
        assert_eq!(mixed_plan.total_rows(), 5);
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

    fn sample_bq_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    fn sample_bq_batch(schema: &SchemaRef, ids: &[i64], names: &[Option<&str>]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
            ],
        )
        .expect("batch")
    }

    fn encode_ipc_stream(schema: &Schema, batches: &[RecordBatch]) -> Bytes {
        let mut writer = StreamWriter::try_new(Vec::new(), schema).expect("writer");
        for batch in batches {
            writer.write(batch).expect("write");
        }
        writer.finish().expect("finish");
        Bytes::from(writer.into_inner().expect("inner"))
    }

    #[tokio::test]
    async fn bigquery_arrow_stream_decodes_multi_batch_storage_read_and_ipc_chunks() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let schema = sample_bq_schema();
        let b1 = sample_bq_batch(&schema, &[1, 2], &[Some("a"), None]);
        let b2 = sample_bq_batch(&schema, &[3, 4, 5], &[Some("c"), Some("d"), Some("e")]);

        // Storage Read style: separate schema frame + bare RecordBatch frames.
        let combined = encode_ipc_stream(schema.as_ref(), &[b1.clone(), b2.clone()]);
        let plan = ArrowAppendPlan::build_bytes(combined.clone(), BigQueryWriteMode::Default)
            .expect("plan");
        assert_eq!(plan.requests.len(), 2);

        let mut sr_stream = BigQueryArrowStream::from_storage_read_chunks(
            plan.schema.clone(),
            vec![
                plan.requests[0].record_batch.clone(),
                plan.requests[1].record_batch.clone(),
            ],
            None,
        )
        .expect("storage read stream");
        assert_eq!(sr_stream.schema(), schema);
        assert!(sr_stream.cancel_handle().is_none());

        let first = sr_stream.next_batch().await.expect("b1").expect("ok");
        let second = sr_stream.next_batch().await.expect("b2").expect("ok");
        assert_eq!(first.num_rows(), 2);
        assert_eq!(second.num_rows(), 3);
        assert!(sr_stream.next_batch().await.is_none());
        assert!(sr_stream.next_batch().await.is_none());

        // Complete IPC stream chunks including a VTBARROW-framed chunk.
        let ipc1 = encode_ipc_stream(schema.as_ref(), std::slice::from_ref(&b1));
        let ipc2 = encode_ipc_stream(schema.as_ref(), std::slice::from_ref(&b2));
        let mut vtbarrow = Vec::with_capacity(ShmArrowFrameHeader::SIZE + ipc2.len());
        vtbarrow.extend_from_slice(
            &ShmArrowFrameHeader {
                magic: *SHM_ARROW_MAGIC,
                byte_len: ipc2.len() as u64,
            }
            .to_bytes(),
        );
        vtbarrow.extend_from_slice(&ipc2);

        let mut ipc_stream =
            BigQueryArrowStream::from_ipc_chunks(vec![ipc1, Bytes::from(vtbarrow)], None, None)
                .expect("ipc stream");
        assert_eq!(ipc_stream.schema(), schema);
        let mut total_rows = 0usize;
        while let Some(batch) = ipc_stream.next_batch().await {
            total_rows += batch.expect("batch").num_rows();
        }
        assert_eq!(total_rows, 5);

        // Channel-backed stream seam.
        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(b1)).await.expect("send b1");
        tx.send(Ok(b2)).await.expect("send b2");
        drop(tx);
        let mut chan_stream = BigQueryArrowStream::from_channel(Arc::clone(&schema), rx, None);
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
    async fn bigquery_arrow_stream_zero_row_preserves_schema() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let schema = sample_bq_schema();
        let schema_only_ipc = encode_ipc_stream(schema.as_ref(), &[]);
        let parsed = parse_ipc_stream_frames(&schema_only_ipc).expect("parse");
        let schema_frame = schema_only_ipc.slice(parsed.schema_range);

        let mut empty_sr =
            BigQueryArrowStream::from_storage_read_chunks(schema_frame, Vec::new(), None)
                .expect("empty storage read stream");
        assert_eq!(empty_sr.schema(), schema);
        assert!(empty_sr.next_batch().await.is_none());

        let mut empty_ipc = BigQueryArrowStream::from_ipc_chunks(vec![schema_only_ipc], None, None)
            .expect("schema-only ipc");
        assert_eq!(empty_ipc.schema(), schema);
        assert!(empty_ipc.next_batch().await.is_none());

        let mut empty_fallback =
            BigQueryArrowStream::from_ipc_chunks(Vec::new(), Some(Arc::clone(&schema)), None)
                .expect("fallback schema");
        assert_eq!(empty_fallback.schema(), schema);
        assert!(empty_fallback.next_batch().await.is_none());

        let (tx, rx) = mpsc::channel(1);
        drop(tx);
        let mut empty_chan = BigQueryArrowStream::from_channel(Arc::clone(&schema), rx, None);
        assert_eq!(empty_chan.schema(), schema);
        assert!(empty_chan.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn bigquery_arrow_stream_rejects_invalid_payloads_and_maps_errors() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let schema = sample_bq_schema();
        let schema_only = encode_ipc_stream(schema.as_ref(), &[]);

        assert!(matches!(
            BigQueryArrowStream::from_storage_read_chunks(Bytes::new(), Vec::new(), None),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            BigQueryArrowStream::from_storage_read_chunks(
                Bytes::from_static(b"\xff\xff\xff"),
                Vec::new(),
                None,
            ),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            BigQueryArrowStream::from_ipc_chunks(Vec::new(), None, None),
            Err(TransportError::InvalidConfig(_))
        ));

        let mut corrupt_stream = BigQueryArrowStream::from_storage_read_chunks(
            schema_only,
            vec![Bytes::from_static(b"not-valid-arrow-ipc-frame")],
            None,
        )
        .expect("valid schema");
        let err = corrupt_stream
            .next_batch()
            .await
            .expect("error item")
            .expect_err("corrupt batch must fail");
        assert!(matches!(err, TransportError::InvalidConfig(_)));
        assert!(corrupt_stream.next_batch().await.is_none());

        // Schema mismatch between chunks must fail cleanly.
        let other_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let other_batch = RecordBatch::try_new(
            Arc::clone(&other_schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .expect("other batch");
        let mismatch_ipc = encode_ipc_stream(other_schema.as_ref(), &[other_batch]);
        let mut mismatch_stream = BigQueryArrowStream::from_ipc_chunks(
            vec![mismatch_ipc],
            Some(Arc::clone(&schema)),
            None,
        )
        .expect("init");
        assert!(matches!(
            mismatch_stream.next_batch().await.expect("item"),
            Err(TransportError::InvalidConfig(_))
        ));

        assert!(matches!(
            bigquery_error_to_transport(BigQueryError::Api {
                status: 499,
                message: "cancelled".into(),
                reason: None,
                canonical_status: Some("CANCELLED".into()),
            }),
            TransportError::Cancelled
        ));
        assert!(matches!(
            bigquery_error_to_transport(BigQueryError::InvalidArgument(
                "BigQuery client is closed".into(),
            )),
            TransportError::Closed
        ));
        assert!(matches!(
            bigquery_error_to_transport(BigQueryError::InvalidArgument("bad sql".into())),
            TransportError::InvalidConfig(_)
        ));
        assert!(matches!(
            bigquery_error_to_transport(BigQueryError::Http("connection reset".into())),
            TransportError::Io(_)
        ));
    }

    #[tokio::test]
    async fn bigquery_arrow_stream_cancel_handle_signals_and_aborts() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let schema = sample_bq_schema();
        let b1 = sample_bq_batch(&schema, &[1], &[Some("a")]);
        let b2 = sample_bq_batch(&schema, &[2], &[Some("b")]);
        let ipc1 = encode_ipc_stream(schema.as_ref(), std::slice::from_ref(&b1));
        let ipc2 = encode_ipc_stream(schema.as_ref(), std::slice::from_ref(&b2));

        let fired = Arc::new(AtomicBool::new(false));
        let cancel: Arc<dyn CancelHandle> = Arc::new(FlagCancel {
            fired: Arc::clone(&fired),
        });
        let mut stream = BigQueryArrowStream::from_ipc_chunks(vec![ipc1, ipc2], None, Some(cancel))
            .expect("stream");
        assert_eq!(
            stream
                .next_batch()
                .await
                .expect("b1")
                .expect("ok")
                .num_rows(),
            1
        );

        let handle = stream.cancel_handle().expect("cancel handle");
        handle.cancel().await.expect("cancel ok");
        assert!(fired.load(Ordering::SeqCst));

        let err = stream
            .next_batch()
            .await
            .expect("cancel err")
            .expect_err("must yield Cancelled");
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));
        assert!(stream.next_batch().await.is_none());

        let fired_chan = Arc::new(AtomicBool::new(false));
        let cancel_chan: Arc<dyn CancelHandle> = Arc::new(FlagCancel {
            fired: Arc::clone(&fired_chan),
        });
        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(b1)).await.expect("send");
        let mut chan_stream =
            BigQueryArrowStream::from_channel(Arc::clone(&schema), rx, Some(cancel_chan));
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
        assert!(chan_stream.next_batch().await.is_none());

        // Cancelling while a consumer is parked on an idle open channel must wake promptly.
        let fired_parked = Arc::new(AtomicBool::new(false));
        let cancel_parked: Arc<dyn CancelHandle> = Arc::new(FlagCancel {
            fired: Arc::clone(&fired_parked),
        });
        let (_idle_tx, idle_rx) = mpsc::channel::<Result<RecordBatch, TransportError>>(1);
        let mut parked_stream =
            BigQueryArrowStream::from_channel(Arc::clone(&schema), idle_rx, Some(cancel_parked));
        let parked_handle = parked_stream.cancel_handle().expect("handle");
        let consumer = tokio::spawn(async move { parked_stream.next_batch().await });
        tokio::task::yield_now().await;
        parked_handle.cancel().await.expect("cancel");
        assert!(fired_parked.load(Ordering::SeqCst));
        let parked_err = tokio::time::timeout(std::time::Duration::from_secs(2), consumer)
            .await
            .expect("parked stream must wake on cancel")
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(matches!(parked_err, TransportError::Cancelled));
    }

    #[test]
    fn decode_storage_read_schema_and_compressed_batches_round_trip() {
        use arrow_ipc::CompressionType;
        use arrow_ipc::writer::IpcWriteOptions;

        let schema = sample_bq_schema();
        let batch = sample_bq_batch(
            &schema,
            &[10, 20, 30],
            &[Some("alpha"), None, Some("gamma")],
        );

        for compression in [
            None,
            Some(CompressionType::LZ4_FRAME),
            Some(CompressionType::ZSTD),
        ] {
            let options = IpcWriteOptions::default()
                .try_with_compression(compression)
                .expect("write options");
            let mut stream_bytes = Vec::new();
            let mut writer =
                StreamWriter::try_new_with_options(&mut stream_bytes, schema.as_ref(), options)
                    .expect("writer");
            let schema_end = writer.get_ref().len();
            writer.write(&batch).expect("write batch");
            let batch_end = writer.get_ref().len();
            writer.finish().expect("finish");

            let schema_frame = &stream_bytes[..schema_end];
            let batch_frame = &stream_bytes[schema_end..batch_end];

            let decoded_schema =
                decode_storage_read_schema(schema_frame).expect("decode schema frame");
            assert_eq!(decoded_schema, schema);

            let decoded_batch = decode_storage_read_record_batch(&decoded_schema, batch_frame)
                .expect("decode record batch frame");
            assert_eq!(decoded_batch, batch);
        }

        assert!(matches!(
            decode_storage_read_schema(&[]),
            Err(BigQueryError::InvalidArgument(_))
        ));
        assert!(matches!(
            decode_storage_read_record_batch(&schema, &[]),
            Err(BigQueryError::InvalidArgument(_))
        ));
        assert!(matches!(
            decode_storage_read_record_batch(&schema, b"corrupt-frame"),
            Err(BigQueryError::InvalidArgument(_))
        ));
    }
}
