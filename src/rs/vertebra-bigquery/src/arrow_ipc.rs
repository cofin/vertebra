//! BigQuery Storage Read/Write shared-memory `VTBARROW` IPC writers and Arrow frame planners.

use std::io::Cursor;
use std::sync::Arc;

use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use bytes::Bytes;
use google_cloud_bigquery::model as bq_model;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::{
    ArrowFfiInput, project_record_batch, record_batch_logical_memory_size, resolve_column_indices,
    unpack_dictionary_batch,
};
use vertebra_db::arrow_shm::{
    ARROW_IPC_EOS_MARKER, SHM_ARROW_MAGIC, ShmArrowFrameHeader, ShmArrowStreamWriter,
};
use vertebra_db::py_broker::next_shm_name;

use crate::client::BigQueryError;
use crate::codec::BigQueryWriteMode;

/// Maximum Arrow payload size per `AppendRowsRequest` message (`9 MiB` safe bound under `10 MiB` limit).
pub const MAX_APPEND_ROWS_CHUNK_BYTES: usize = 9 * 1024 * 1024;

/// Conservative IPC framing headroom reserved when estimating batch splits before serialization.
pub const APPEND_ROWS_FRAME_HEADROOM_BYTES: usize = 64 * 1024;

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

pub(crate) fn write_read_rows_batches_to_shm(
    schema_bytes: &[u8],
    mut results_by_stream: Vec<(usize, Vec<(Bytes, usize)>)>,
) -> Result<(String, usize, usize, Arc<ShmRegion>), BigQueryError> {
    let shm_name = next_shm_name(BIGQUERY_SHM_PREFIX, BIGQUERY_SHM_SEP);
    let mut writer = ShmArrowStreamWriter::create(&shm_name, 64 * 1024, schema_bytes)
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

        let raw = stream.as_ref();
        let mut pos = 0usize;
        let mut schema: Option<Bytes> = None;
        let mut requests = Vec::new();
        let mut running_rows = 0i64;

        while pos < raw.len() {
            if raw[pos..].starts_with(&ARROW_IPC_EOS_MARKER) {
                break;
            }
            if raw.len() - pos < 8 {
                return Err(BigQueryError::InvalidArgument(format!(
                    "truncated Arrow IPC message header at byte {pos}"
                )));
            }
            if raw[pos..pos + 4] != [0xFF, 0xFF, 0xFF, 0xFF] {
                return Err(BigQueryError::InvalidArgument(format!(
                    "Arrow IPC message at byte {pos} lacks the 0xFFFFFFFF continuation marker"
                )));
            }
            let meta_size =
                u32::from_le_bytes([raw[pos + 4], raw[pos + 5], raw[pos + 6], raw[pos + 7]])
                    as usize;
            if meta_size == 0 {
                break;
            }
            let padded_meta = meta_size.checked_add(7).map(|n| n & !7).ok_or_else(|| {
                BigQueryError::InvalidArgument(format!("truncated Arrow IPC message at byte {pos}"))
            })?;
            let meta_start = pos + 8;
            let meta_end = meta_start
                .checked_add(padded_meta)
                .filter(|&end| end <= raw.len())
                .ok_or_else(|| {
                    BigQueryError::InvalidArgument(format!(
                        "truncated Arrow IPC message at byte {pos}"
                    ))
                })?;

            let fb = &raw[meta_start..meta_start + meta_size];
            let header = ArrowMessageHeader::parse(fb)?;
            let padded_body = header
                .body_len
                .checked_add(7)
                .map(|n| n & !7)
                .ok_or_else(|| {
                    BigQueryError::InvalidArgument(format!(
                        "truncated Arrow IPC message at byte {pos}"
                    ))
                })?;
            let frame_end = meta_end
                .checked_add(padded_body)
                .filter(|&end| end <= raw.len())
                .ok_or_else(|| {
                    BigQueryError::InvalidArgument(format!(
                        "truncated Arrow IPC message at byte {pos}"
                    ))
                })?;

            let frame_bytes = stream.slice(pos..frame_end);
            match header.header_type {
                1 => {
                    if schema.is_some() {
                        return Err(BigQueryError::InvalidArgument(
                            "Arrow IPC stream contains more than one Schema message".to_string(),
                        ));
                    }
                    schema = Some(frame_bytes);
                }
                2 => {
                    return Err(BigQueryError::InvalidArgument(
                        "dictionary-encoded Arrow columns are not supported by AppendRows; cast dictionary columns to their value type before appending".to_string(),
                    ));
                }
                3 => {
                    if schema.is_none() {
                        return Err(BigQueryError::InvalidArgument(
                            "Arrow IPC stream must start with a Schema message".to_string(),
                        ));
                    }
                    if header.row_count == 0 {
                        pos = frame_end;
                        continue;
                    }
                    let index = requests.len();
                    let len = frame_bytes.len();
                    if len > MAX_APPEND_ROWS_CHUNK_BYTES {
                        return Err(BigQueryError::InvalidArgument(format!(
                            "Arrow record batch {index} is {len} bytes; AppendRows accepts at most {MAX_APPEND_ROWS_CHUNK_BYTES} bytes per request; split the batch"
                        )));
                    }
                    let offset = match mode {
                        BigQueryWriteMode::Default => None,
                        BigQueryWriteMode::Committed
                        | BigQueryWriteMode::Pending
                        | BigQueryWriteMode::Buffered => Some(running_rows),
                    };
                    running_rows += header.row_count;
                    requests.push(ArrowAppendRequest {
                        record_batch: frame_bytes,
                        row_count: header.row_count,
                        offset,
                    });
                }
                t => {
                    return Err(BigQueryError::InvalidArgument(format!(
                        "unsupported Arrow IPC message type {t}"
                    )));
                }
            }
            pos = frame_end;
        }

        let Some(schema) = schema else {
            return Ok(Self::default());
        };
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
        let reader = StreamReader::try_new(Cursor::new(stripped.as_ref()), None).map_err(|e| {
            BigQueryError::InvalidArgument(format!("failed to decode Arrow IPC stream: {e}"))
        })?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch in reader {
            let batch = batch.map_err(|e| {
                BigQueryError::InvalidArgument(format!("failed to read Arrow IPC batch: {e}"))
            })?;
            batches.push(batch);
        }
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

struct ArrowMessageHeader {
    header_type: u8,
    body_len: usize,
    row_count: i64,
}

impl ArrowMessageHeader {
    fn parse(fb: &[u8]) -> Result<Self, BigQueryError> {
        let root_offset = read_u32_le(fb, 0)? as usize;
        let vtable_rel = read_i32_le(fb, root_offset)? as i64;
        let vtable_pos_i64 = (root_offset as i64) - vtable_rel;
        if vtable_pos_i64 < 0 || (vtable_pos_i64 as usize) >= fb.len() {
            return Err(BigQueryError::InvalidArgument(
                "malformed Arrow flatbuffer: vtable offset out of range".to_string(),
            ));
        }
        let vtable_pos = vtable_pos_i64 as usize;
        let vtable_len = read_u16_le(fb, vtable_pos)? as usize;
        if vtable_len < 4
            || vtable_pos
                .checked_add(vtable_len)
                .is_none_or(|end| end > fb.len())
        {
            return Err(BigQueryError::InvalidArgument(
                "malformed Arrow flatbuffer: vtable length out of range".to_string(),
            ));
        }

        let read_vtable_slot = |slot_offset: usize| -> Result<usize, BigQueryError> {
            if slot_offset + 2 > vtable_len {
                return Ok(0);
            }
            Ok(read_u16_le(fb, vtable_pos + slot_offset)? as usize)
        };

        let header_type_off = read_vtable_slot(6)?;
        if header_type_off == 0 {
            return Err(BigQueryError::InvalidArgument(
                "malformed Arrow flatbuffer: header_type slot unset".to_string(),
            ));
        }
        let header_type_pos = root_offset.checked_add(header_type_off).ok_or_else(|| {
            BigQueryError::InvalidArgument(
                "malformed Arrow flatbuffer: header_type offset overflow".to_string(),
            )
        })?;
        let header_type = *fb.get(header_type_pos).ok_or_else(|| {
            BigQueryError::InvalidArgument(format!(
                "malformed Arrow flatbuffer: offset {header_type_pos} out of range"
            ))
        })?;

        let body_len_off = read_vtable_slot(10)?;
        let body_len_i64 = if body_len_off == 0 {
            0
        } else {
            let p = root_offset.checked_add(body_len_off).ok_or_else(|| {
                BigQueryError::InvalidArgument(
                    "malformed Arrow flatbuffer: bodyLength offset overflow".to_string(),
                )
            })?;
            read_i64_le(fb, p)?
        };
        if body_len_i64 < 0 {
            return Err(BigQueryError::InvalidArgument(format!(
                "malformed Arrow flatbuffer: negative bodyLength {body_len_i64}"
            )));
        }
        let body_len = usize::try_from(body_len_i64).map_err(|_| {
            BigQueryError::InvalidArgument(
                "malformed Arrow flatbuffer: bodyLength overflows usize".to_string(),
            )
        })?;

        let mut row_count = 0i64;
        if header_type == 3 {
            let header_off = read_vtable_slot(8)?;
            if header_off > 0 {
                let union_loc = root_offset.checked_add(header_off).ok_or_else(|| {
                    BigQueryError::InvalidArgument(
                        "malformed Arrow flatbuffer: header offset overflow".to_string(),
                    )
                })?;
                let rel = read_u32_le(fb, union_loc)? as i64;
                let rb_table_i64 = (union_loc as i64) + rel;
                if rb_table_i64 < 0 || (rb_table_i64 as usize) >= fb.len() {
                    return Err(BigQueryError::InvalidArgument(
                        "malformed Arrow flatbuffer: RecordBatch table offset out of range"
                            .to_string(),
                    ));
                }
                let rb_table = rb_table_i64 as usize;
                let rb_vtable_rel = read_i32_le(fb, rb_table)? as i64;
                let rb_vtable_i64 = (rb_table as i64) - rb_vtable_rel;
                if rb_vtable_i64 < 0 || (rb_vtable_i64 as usize) >= fb.len() {
                    return Err(BigQueryError::InvalidArgument(
                        "malformed Arrow flatbuffer: RecordBatch vtable offset out of range"
                            .to_string(),
                    ));
                }
                let rb_vtable = rb_vtable_i64 as usize;
                let rb_vtable_len = read_u16_le(fb, rb_vtable)? as usize;
                if rb_vtable_len < 4
                    || rb_vtable
                        .checked_add(rb_vtable_len)
                        .is_none_or(|end| end > fb.len())
                {
                    return Err(BigQueryError::InvalidArgument(
                        "malformed Arrow flatbuffer: RecordBatch vtable length out of range"
                            .to_string(),
                    ));
                }
                if 6 <= rb_vtable_len {
                    let len_off = read_u16_le(fb, rb_vtable + 4)? as usize;
                    if len_off > 0 {
                        let lp = rb_table.checked_add(len_off).ok_or_else(|| {
                            BigQueryError::InvalidArgument(
                                "malformed Arrow flatbuffer: RecordBatch.length offset overflow"
                                    .to_string(),
                            )
                        })?;
                        row_count = read_i64_le(fb, lp)?;
                    }
                }
            }
            if row_count < 0 {
                return Err(BigQueryError::InvalidArgument(format!(
                    "malformed Arrow flatbuffer: negative RecordBatch length {row_count}"
                )));
            }
        }

        Ok(Self {
            header_type,
            body_len,
            row_count,
        })
    }
}

fn read_u16_le(fb: &[u8], at: usize) -> Result<u16, BigQueryError> {
    let slice = fb.get(at..at + 2).ok_or_else(|| {
        BigQueryError::InvalidArgument(format!(
            "malformed Arrow flatbuffer: offset {at} out of range"
        ))
    })?;
    Ok(u16::from_le_bytes([slice[0], slice[1]]))
}

fn read_u32_le(fb: &[u8], at: usize) -> Result<u32, BigQueryError> {
    let slice = fb.get(at..at + 4).ok_or_else(|| {
        BigQueryError::InvalidArgument(format!(
            "malformed Arrow flatbuffer: offset {at} out of range"
        ))
    })?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_i32_le(fb: &[u8], at: usize) -> Result<i32, BigQueryError> {
    let slice = fb.get(at..at + 4).ok_or_else(|| {
        BigQueryError::InvalidArgument(format!(
            "malformed Arrow flatbuffer: offset {at} out of range"
        ))
    })?;
    Ok(i32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_i64_le(fb: &[u8], at: usize) -> Result<i64, BigQueryError> {
    let slice = fb.get(at..at + 8).ok_or_else(|| {
        BigQueryError::InvalidArgument(format!(
            "malformed Arrow flatbuffer: offset {at} out of range"
        ))
    })?;
    Ok(i64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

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
}
