//! BigQuery Storage Read/Write shared-memory `VTBARROW` IPC writers and Arrow frame planners.

use std::sync::Arc;

use arrow_ipc::writer::StreamWriter;
use bytes::Bytes;
use google_cloud_bigquery::model as bq_model;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::{
    ArrowFfiInput, decode_arrow_ipc_stream_guarded, project_record_batch,
    record_batch_logical_memory_size, resolve_column_indices, unpack_dictionary_batch,
};
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::arrow_shm::{
    ARROW_IPC_EOS_MARKER, IpcDataFrameKind, SHM_ARROW_MAGIC, ShmArrowFrameHeader,
    ShmArrowStreamWriter, parse_ipc_stream_frames,
};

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

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_array::{Array, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray};
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::{DataType, Field, Schema};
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
}
