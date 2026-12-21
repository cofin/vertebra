//! LZ4_FRAME decompression, Databricks-to-Arrow schema mapping, and streaming `VTBARROW` SHM writer.

use std::io::Read as _;
use std::sync::Arc;

use arrow_ipc::writer::StreamWriter;
use arrow_ipc::{MessageHeader, convert::try_fb_to_schema, root_as_message};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use lz4_flex::frame::FrameDecoder;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{
    ARROW_IPC_EOS_MARKER, ArrowIpcDelivery, ShmArrowStreamWriter, write_batches_to_shm_ipc,
};
use vertebra_db::py_broker::next_shm_name;

use crate::codec::DatabricksColumnSchema;
use crate::errors::DatabricksError;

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

struct ParsedIpcStream<'a> {
    schema_frame: &'a [u8],
    schema_fb: &'a [u8],
    data_frames: Vec<(&'a [u8], usize)>,
    saw_record_batch: bool,
}

fn parse_ipc_stream_frames(raw: &[u8]) -> Result<ParsedIpcStream<'_>, DatabricksError> {
    let mut pos = 0usize;
    let mut schema_frame: Option<&[u8]> = None;
    let mut schema_fb: Option<&[u8]> = None;
    let mut data_frames = Vec::new();
    let mut saw_record_batch = false;

    while pos < raw.len() {
        if raw[pos..].starts_with(&ARROW_IPC_EOS_MARKER) {
            break;
        }
        if raw.len() - pos < 8 {
            return Err(DatabricksError::Codec(format!(
                "truncated Arrow IPC message header at byte {pos}"
            )));
        }
        if raw[pos..pos + 4] != [0xFF, 0xFF, 0xFF, 0xFF] {
            return Err(DatabricksError::Codec(format!(
                "Arrow IPC message at byte {pos} missing 0xFFFFFFFF continuation marker"
            )));
        }
        let meta_size =
            u32::from_le_bytes([raw[pos + 4], raw[pos + 5], raw[pos + 6], raw[pos + 7]]) as usize;
        if meta_size == 0 {
            break;
        }
        let padded_meta = meta_size
            .checked_add(7)
            .map(|n| n & !7)
            .ok_or_else(|| DatabricksError::Codec("Arrow IPC metadata length overflow".into()))?;
        let meta_start = pos + 8;
        let meta_end = meta_start
            .checked_add(padded_meta)
            .filter(|&end| end <= raw.len())
            .ok_or_else(|| {
                DatabricksError::Codec(format!("truncated Arrow IPC metadata at byte {pos}"))
            })?;

        let fb = &raw[meta_start..meta_start + meta_size];
        let msg = root_as_message(fb).map_err(|err| {
            DatabricksError::Codec(format!(
                "malformed Arrow IPC flatbuffer at byte {pos}: {err}"
            ))
        })?;
        let body_len_i64 = msg.bodyLength();
        if body_len_i64 < 0 {
            return Err(DatabricksError::Codec(format!(
                "negative Arrow IPC bodyLength {body_len_i64} at byte {pos}"
            )));
        }
        let body_len = usize::try_from(body_len_i64).map_err(|_| {
            DatabricksError::Codec("Arrow IPC bodyLength overflows usize".to_string())
        })?;
        let padded_body = body_len
            .checked_add(7)
            .map(|n| n & !7)
            .ok_or_else(|| DatabricksError::Codec("Arrow IPC body length overflow".into()))?;
        let frame_end = meta_end
            .checked_add(padded_body)
            .filter(|&end| end <= raw.len())
            .ok_or_else(|| {
                DatabricksError::Codec(format!("truncated Arrow IPC body at byte {pos}"))
            })?;

        let frame = &raw[pos..frame_end];
        match msg.header_type() {
            MessageHeader::Schema => {
                if schema_frame.is_some() {
                    return Err(DatabricksError::Codec(
                        "Arrow IPC chunk contains multiple Schema messages".to_string(),
                    ));
                }
                schema_frame = Some(frame);
                schema_fb = Some(fb);
            }
            MessageHeader::RecordBatch => {
                if schema_frame.is_none() {
                    return Err(DatabricksError::Codec(
                        "Arrow IPC chunk has RecordBatch before Schema".to_string(),
                    ));
                }
                let rb = msg.header_as_record_batch().ok_or_else(|| {
                    DatabricksError::Codec("malformed RecordBatch header in Arrow IPC".to_string())
                })?;
                let rows_i64 = rb.length();
                if rows_i64 < 0 {
                    return Err(DatabricksError::Codec(format!(
                        "negative RecordBatch row count {rows_i64}"
                    )));
                }
                let rows = usize::try_from(rows_i64).map_err(|_| {
                    DatabricksError::Codec("RecordBatch row count overflows usize".to_string())
                })?;
                saw_record_batch = true;
                data_frames.push((frame, rows));
            }
            MessageHeader::DictionaryBatch => {
                if schema_frame.is_none() {
                    return Err(DatabricksError::Codec(
                        "Arrow IPC chunk has DictionaryBatch before Schema".to_string(),
                    ));
                }
                data_frames.push((frame, 0));
            }
            other => {
                return Err(DatabricksError::Codec(format!(
                    "unsupported Arrow IPC message header type: {other:?}"
                )));
            }
        }
        pos = frame_end;
    }

    let (Some(schema_frame), Some(schema_fb)) = (schema_frame, schema_fb) else {
        return Err(DatabricksError::Codec(
            "Arrow IPC chunk missing Schema message".to_string(),
        ));
    };

    Ok(ParsedIpcStream {
        schema_frame,
        schema_fb,
        data_frames,
        saw_record_batch,
    })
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
        let parsed = parse_ipc_stream_frames(ipc_bytes)?;

        if self.writer.is_none() {
            let schema = decode_schema_from_fb(parsed.schema_fb)?;
            let writer = ShmArrowStreamWriter::create(
                &self.shm_name,
                DEFAULT_SHM_INITIAL_CAPACITY,
                parsed.schema_frame,
            )
            .map_err(DatabricksError::Shm)?;
            self.canonical_schema_frame = parsed.schema_frame.to_vec();
            self.canonical_schema = Some(schema);
            self.writer = Some(writer);
        } else if parsed.schema_frame != self.canonical_schema_frame.as_slice() {
            let incoming_schema = decode_schema_from_fb(parsed.schema_fb)?;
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

        for (frame, frame_rows) in parsed.data_frames {
            writer
                .append_ipc_frame(frame, frame_rows)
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
        match write_batches_to_shm_ipc(&self.shm_name, &schema, &[], 0)
            .map_err(DatabricksError::Shm)?
        {
            ArrowIpcDelivery::Shm {
                shm_name,
                byte_len,
                row_count,
                region,
            } => Ok((shm_name, byte_len, row_count, region)),
            ArrowIpcDelivery::Inline { .. } => {
                unreachable!("inline_threshold == 0 always delivers Shm")
            }
        }
    }
}

/// Write a slice of uncompressed Arrow IPC streams into one unregistered `VTBARROW` SHM region.
pub fn write_arrow_streams_to_shm(
    fallback_columns: &[DatabricksColumnSchema],
    ipc_streams: &[Bytes],
) -> Result<(String, usize, usize, Arc<ShmRegion>), DatabricksError> {
    let mut stream = DatabricksArrowShmStream::new(fallback_columns)?;
    for chunk in ipc_streams {
        stream.append_ipc_stream(chunk, None)?;
    }
    stream.finish()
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

        let (_name, byte_len, total_rows, region) =
            write_arrow_streams_to_shm(&cols, &[]).expect("empty shm");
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
}
