//! Gzip/Zstd Arrow IPC decompression, Snowflake-to-Arrow schema mapping, row conversion, and
//! streaming `VTBARROW` SHM / inline delivery builder.

use std::io::Read as _;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder, Int64Builder,
    StringBuilder, Time64NanosecondBuilder, TimestampNanosecondBuilder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, NullArray, RecordBatch,
    StringArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_ipc::writer::StreamWriter;
use arrow_ipc::{convert::try_fb_to_schema, root_as_message};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Timelike as _};
use flate2::read::GzDecoder;
use serde_json::Value;
use vertebra_db::arrow_ffi::{scan_arrow_ipc_stream, unpack_dictionary_batch};
use vertebra_db::arrow_shm::{
    ArrowIpcDelivery, IpcDataFrameKind, MAX_INLINE_ARROW_IPC_BYTES, ShmArrowStreamWriter,
    ThresholdArrowBatchWriter, next_shm_name, parse_ipc_stream_frames,
    write_batches_to_shm_unregistered,
};

use crate::codec::{SnowflakeCellValue, SnowflakeColumnMeta};
use crate::errors::SnowflakeError;

/// Default initial byte capacity for Snowflake shared-memory Arrow regions (`64 KiB`).
pub const DEFAULT_SHM_INITIAL_CAPACITY: usize = 64 * 1024;

/// Default maximum decompressed byte size allowed per Arrow IPC chunk (`512 MiB`).
pub const DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES: usize = 512 * 1024 * 1024;

const SNOWFLAKE_SHM_PREFIX: &str = "/vtb-sf";
const SNOWFLAKE_SHM_SEP: char = '-';

const GZIP_MAGIC: [u8; 2] = [0x1F, 0x8B];
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// Generate a process-unique POSIX shared-memory name with prefix `/vtb-sf-`.
#[must_use]
pub fn next_snowflake_shm_name() -> String {
    next_shm_name(SNOWFLAKE_SHM_PREFIX, SNOWFLAKE_SHM_SEP)
}

/// Compression codec for an Arrow IPC partition payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunkCompression {
    None,
    Gzip,
    Zstd,
}

impl ChunkCompression {
    /// Resolve compression from an optional hint (`"gzip"`, `"zstd"`, `"none"`) or magic bytes.
    #[must_use]
    pub fn detect(hint: Option<&str>, payload: &[u8]) -> Self {
        if let Some(raw) = hint {
            match raw.trim().to_ascii_lowercase().as_str() {
                "gzip" | "gz" => return Self::Gzip,
                "zstd" | "zst" => return Self::Zstd,
                "none" | "raw" | "uncompressed" => return Self::None,
                _ => {}
            }
        }
        if payload.len() >= 2 && payload[..2] == GZIP_MAGIC {
            Self::Gzip
        } else if payload.len() >= 4 && payload[..4] == ZSTD_MAGIC {
            Self::Zstd
        } else {
            Self::None
        }
    }
}

/// Decompress an Arrow IPC chunk under a hard `max_bytes` bound, rejecting empty or truncated streams.
pub fn decompress_arrow_chunk(
    payload: &[u8],
    encoding: ChunkCompression,
    max_bytes: usize,
) -> Result<Vec<u8>, SnowflakeError> {
    if payload.is_empty() {
        return Err(SnowflakeError::Codec(
            "cannot decompress empty Arrow chunk payload".to_string(),
        ));
    }
    if max_bytes == 0 {
        return Err(SnowflakeError::Codec(
            "max_bytes limit must be greater than zero".to_string(),
        ));
    }
    let limit = (max_bytes as u64).saturating_add(1);

    match encoding {
        ChunkCompression::None => {
            if payload.len() > max_bytes {
                return Err(SnowflakeError::Codec(format!(
                    "Arrow IPC chunk exceeded limit of {max_bytes} bytes"
                )));
            }
            Ok(payload.to_vec())
        }
        ChunkCompression::Gzip => {
            let mut decoder = GzDecoder::new(payload).take(limit);
            let mut out = Vec::new();
            decoder.read_to_end(&mut out).map_err(|err| {
                SnowflakeError::Codec(format!("failed to decompress gzip Arrow chunk: {err}"))
            })?;
            if out.len() > max_bytes {
                return Err(SnowflakeError::Codec(format!(
                    "decompressed gzip Arrow chunk exceeded limit of {max_bytes} bytes"
                )));
            }
            if out.is_empty() {
                return Err(SnowflakeError::Codec(
                    "decompressed gzip Arrow chunk is empty".to_string(),
                ));
            }
            Ok(out)
        }
        ChunkCompression::Zstd => {
            let raw_decoder = zstd::stream::read::Decoder::new(payload).map_err(|err| {
                SnowflakeError::Codec(format!("failed initializing zstd Arrow decoder: {err}"))
            })?;
            let mut decoder = raw_decoder.take(limit);
            let mut out = Vec::new();
            decoder.read_to_end(&mut out).map_err(|err| {
                SnowflakeError::Codec(format!("failed to decompress zstd Arrow chunk: {err}"))
            })?;
            if out.len() > max_bytes {
                return Err(SnowflakeError::Codec(format!(
                    "decompressed zstd Arrow chunk exceeded limit of {max_bytes} bytes"
                )));
            }
            if out.is_empty() {
                return Err(SnowflakeError::Codec(
                    "decompressed zstd Arrow chunk is empty".to_string(),
                ));
            }
            Ok(out)
        }
    }
}

/// Map Snowflake `resultSetMetaData.rowType` descriptors into an Arrow [`Schema`].
pub fn snowflake_schema_to_arrow(
    row_type: &[SnowflakeColumnMeta],
) -> Result<Schema, SnowflakeError> {
    let mut fields = Vec::with_capacity(row_type.len());
    for col in row_type {
        let lower = col.type_name.trim().to_ascii_lowercase();
        let data_type = match lower.as_str() {
            "fixed" | "number" | "decimal" | "numeric" | "int" | "integer" | "bigint"
            | "smallint" | "tinyint" | "byteint" => {
                let scale = col.scale.unwrap_or(0);
                let precision = col.precision.unwrap_or(38);
                if scale == 0 && precision <= 18 {
                    DataType::Int64
                } else {
                    let p = u8::try_from(precision.clamp(1, 38)).unwrap_or(38);
                    let s = i8::try_from(scale.clamp(-38, i64::from(p))).unwrap_or(0);
                    DataType::Decimal128(p, s)
                }
            }
            "real" | "float" | "float4" | "float8" | "double" | "double precision" => {
                DataType::Float64
            }
            "boolean" | "bool" => DataType::Boolean,
            "text" | "varchar" | "char" | "character" | "string" | "variant" | "object"
            | "array" | "geography" | "geometry" => DataType::Utf8,
            "binary" | "varbinary" => DataType::Binary,
            "date" => DataType::Date32,
            "time" => DataType::Time64(TimeUnit::Nanosecond),
            "timestamp_ntz" => DataType::Timestamp(TimeUnit::Nanosecond, None),
            "timestamp_ltz" | "timestamp_tz" => {
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
            }
            _ => DataType::Utf8,
        };
        fields.push(Field::new(&col.name, data_type, col.nullable));
    }
    Ok(Schema::new(fields))
}

/// Encode an Arrow [`Schema`] with zero record batches and an EOS marker.
pub fn encode_empty_schema_ipc(schema: &Schema) -> Result<Vec<u8>, SnowflakeError> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema)
        .map_err(|err| SnowflakeError::Codec(format!("failed to encode Arrow schema: {err}")))?;
    writer
        .finish()
        .map_err(|err| SnowflakeError::Codec(format!("failed to finish empty Arrow IPC: {err}")))?;
    writer
        .into_inner()
        .map_err(|err| SnowflakeError::Codec(format!("failed to extract empty Arrow IPC: {err}")))
}

fn decode_schema_from_fb(fb: &[u8]) -> Result<Schema, SnowflakeError> {
    let msg = root_as_message(fb).map_err(|err| {
        SnowflakeError::Codec(format!("failed to parse Arrow Schema message: {err}"))
    })?;
    let fb_schema = msg.header_as_schema().ok_or_else(|| {
        SnowflakeError::Codec("Arrow IPC Schema message missing Schema table".to_string())
    })?;
    try_fb_to_schema(fb_schema).map_err(|err| {
        SnowflakeError::Codec(format!("failed to convert Arrow Schema flatbuffer: {err}"))
    })
}

/// Return `true` when two Arrow schemas have identical field counts, names, data types, and nullability.
#[must_use]
pub fn schemas_compatible(expected: &Schema, actual: &Schema) -> bool {
    if expected.fields().len() != actual.fields().len() {
        return false;
    }
    expected
        .fields()
        .iter()
        .zip(actual.fields().iter())
        .all(|(lhs, rhs)| {
            lhs.name() == rhs.name()
                && lhs.data_type() == rhs.data_type()
                && lhs.is_nullable() == rhs.is_nullable()
        })
}

/// Return `true` when `incoming` batches can be spliced under `canonical` in a single IPC stream.
#[must_use]
pub fn schemas_compatible_for_splice(canonical: &Schema, incoming: &Schema) -> bool {
    if canonical.fields().len() != incoming.fields().len() {
        return false;
    }
    canonical
        .fields()
        .iter()
        .zip(incoming.fields().iter())
        .all(|(lhs, rhs)| {
            lhs.name() == rhs.name()
                && lhs.data_type() == rhs.data_type()
                && (lhs.is_nullable() || !rhs.is_nullable())
        })
}

enum DeliverySink {
    Inline {
        buf: Vec<u8>,
        frames: Vec<(Vec<u8>, usize)>,
        row_count: usize,
    },
    Shm(ShmArrowStreamWriter),
}

/// Incremental builder that streams decompressed multi-partition Arrow IPC frames into either
/// an inline buffer (below `threshold_rows` and `64 KiB`) or an unregistered `/vtb-sf-*`
/// shared-memory `VTBARROW` region.
pub struct SnowflakeArrowShmStream {
    fallback_columns: Vec<SnowflakeColumnMeta>,
    shm_name: String,
    threshold_rows: usize,
    max_inline_bytes: usize,
    max_decompressed_chunk_bytes: usize,
    canonical_schema_frame: Vec<u8>,
    canonical_schema: Option<Schema>,
    sink: Option<DeliverySink>,
}

impl SnowflakeArrowShmStream {
    /// Initialize a streaming Arrow delivery builder with threshold-based inline vs SHM delivery.
    pub fn new(
        fallback_columns: &[SnowflakeColumnMeta],
        threshold_rows: usize,
        max_decompressed_chunk_bytes: usize,
    ) -> Self {
        Self {
            fallback_columns: fallback_columns.to_vec(),
            shm_name: next_snowflake_shm_name(),
            threshold_rows,
            max_inline_bytes: MAX_INLINE_ARROW_IPC_BYTES,
            max_decompressed_chunk_bytes,
            canonical_schema_frame: Vec::new(),
            canonical_schema: None,
            sink: None,
        }
    }

    fn ensure_sink_for_schema(
        &mut self,
        schema_frame: &[u8],
        schema_fb: &[u8],
    ) -> Result<(), SnowflakeError> {
        if self.sink.is_none() {
            let schema = decode_schema_from_fb(schema_fb)?;
            let sink = if self.threshold_rows == 0 || schema_frame.len() >= self.max_inline_bytes {
                let writer = ShmArrowStreamWriter::create(
                    &self.shm_name,
                    DEFAULT_SHM_INITIAL_CAPACITY,
                    schema_frame,
                )
                .map_err(SnowflakeError::Shm)?;
                DeliverySink::Shm(writer)
            } else {
                DeliverySink::Inline {
                    buf: schema_frame.to_vec(),
                    frames: Vec::new(),
                    row_count: 0,
                }
            };
            self.canonical_schema_frame = schema_frame.to_vec();
            self.canonical_schema = Some(schema);
            self.sink = Some(sink);
            return Ok(());
        }

        if schema_frame != self.canonical_schema_frame.as_slice() {
            let incoming_schema = decode_schema_from_fb(schema_fb)?;
            let expected = self
                .canonical_schema
                .as_ref()
                .expect("canonical schema initialized alongside sink");
            if !schemas_compatible_for_splice(expected, &incoming_schema) {
                return Err(SnowflakeError::Codec(format!(
                    "Snowflake Arrow IPC chunk schema mismatch: expected {} field(s), got {} field(s)",
                    expected.fields().len(),
                    incoming_schema.fields().len()
                )));
            }
        }
        Ok(())
    }

    /// Borrow the canonical Arrow [`Schema`] once the first partition has been appended.
    #[must_use]
    pub fn canonical_schema(&self) -> Option<&Schema> {
        self.canonical_schema.as_ref()
    }

    /// Encode a single [`RecordBatch`] as an Arrow IPC stream and splice it into this delivery sink.
    pub fn append_record_batch(&mut self, batch: &RecordBatch) -> Result<(), SnowflakeError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).map_err(|err| {
            SnowflakeError::Codec(format!(
                "failed initializing Arrow IPC batch encoder: {err}"
            ))
        })?;
        writer.write(batch).map_err(|err| {
            SnowflakeError::Codec(format!("failed encoding Arrow RecordBatch to IPC: {err}"))
        })?;
        writer.finish().map_err(|err| {
            SnowflakeError::Codec(format!("failed finishing Arrow IPC batch encoder: {err}"))
        })?;
        let ipc_bytes = writer.into_inner().map_err(|err| {
            SnowflakeError::Codec(format!("failed extracting Arrow IPC batch bytes: {err}"))
        })?;
        self.append_ipc_stream(&ipc_bytes)
    }

    fn spill_inline_to_shm(&mut self) -> Result<(), SnowflakeError> {
        let Some(DeliverySink::Inline { frames, .. }) = self.sink.take() else {
            return Ok(());
        };
        let mut writer = ShmArrowStreamWriter::create(
            &self.shm_name,
            DEFAULT_SHM_INITIAL_CAPACITY,
            &self.canonical_schema_frame,
        )
        .map_err(SnowflakeError::Shm)?;
        for (frame_bytes, frame_rows) in frames {
            writer
                .append_ipc_frame(&frame_bytes, frame_rows)
                .map_err(SnowflakeError::Shm)?;
        }
        self.sink = Some(DeliverySink::Shm(writer));
        Ok(())
    }

    /// Append one uncompressed Arrow IPC stream directly into the active inline or SHM sink.
    pub fn append_ipc_stream(&mut self, ipc_bytes: &[u8]) -> Result<(), SnowflakeError> {
        if ipc_bytes.is_empty() {
            return Ok(());
        }
        let _ = scan_arrow_ipc_stream(ipc_bytes).map_err(SnowflakeError::Codec)?;
        let parsed = parse_ipc_stream_frames(ipc_bytes).map_err(SnowflakeError::Codec)?;
        let schema_frame = &ipc_bytes[parsed.schema_range];
        let schema_fb = &ipc_bytes[parsed.schema_fb_range];
        self.ensure_sink_for_schema(schema_frame, schema_fb)?;

        for frame in parsed.data_frames {
            let frame_bytes = &ipc_bytes[frame.range];
            let frame_rows = match frame.kind {
                IpcDataFrameKind::RecordBatch { rows } => rows,
                IpcDataFrameKind::DictionaryBatch => 0,
            };

            let needs_spill = match self.sink.as_ref() {
                Some(DeliverySink::Inline { buf, row_count, .. }) => {
                    row_count.saturating_add(frame_rows) >= self.threshold_rows
                        || buf
                            .len()
                            .saturating_add(frame_bytes.len())
                            .saturating_add(8)
                            >= self.max_inline_bytes
                }
                _ => false,
            };
            if needs_spill {
                self.spill_inline_to_shm()?;
            }

            match self.sink.as_mut().expect("sink initialized") {
                DeliverySink::Inline {
                    buf,
                    frames,
                    row_count,
                } => {
                    buf.extend_from_slice(frame_bytes);
                    frames.push((frame_bytes.to_vec(), frame_rows));
                    *row_count = row_count.saturating_add(frame_rows);
                }
                DeliverySink::Shm(writer) => {
                    writer
                        .append_ipc_frame(frame_bytes, frame_rows)
                        .map_err(SnowflakeError::Shm)?;
                }
            }
        }
        Ok(())
    }

    /// Decompress a raw, gzip, or zstd chunk and append its Arrow IPC frames.
    pub fn append_chunk(
        &mut self,
        payload: &[u8],
        compression_hint: Option<&str>,
    ) -> Result<(), SnowflakeError> {
        if payload.is_empty() {
            return Ok(());
        }
        let compression = ChunkCompression::detect(compression_hint, payload);
        if compression == ChunkCompression::None {
            if payload.len() > self.max_decompressed_chunk_bytes {
                return Err(SnowflakeError::Codec(format!(
                    "Arrow IPC chunk exceeded limit of {} bytes",
                    self.max_decompressed_chunk_bytes
                )));
            }
            self.append_ipc_stream(payload)
        } else {
            let decompressed =
                decompress_arrow_chunk(payload, compression, self.max_decompressed_chunk_bytes)?;
            self.append_ipc_stream(&decompressed)
        }
    }

    /// Finalize into either [`ArrowIpcDelivery::Inline`] or [`ArrowIpcDelivery::Shm`].
    pub fn finish(self) -> Result<ArrowIpcDelivery, SnowflakeError> {
        match self.sink {
            Some(DeliverySink::Shm(writer)) => {
                let row_count = writer.row_count();
                let (shm_name, byte_len, region) =
                    writer.finish_unregistered().map_err(SnowflakeError::Shm)?;
                Ok(ArrowIpcDelivery::Shm {
                    shm_name,
                    byte_len,
                    row_count,
                    region,
                })
            }
            Some(DeliverySink::Inline {
                mut buf, row_count, ..
            }) => {
                buf.extend_from_slice(&vertebra_db::ARROW_IPC_EOS_MARKER);
                let columns = self
                    .canonical_schema
                    .as_ref()
                    .map(|s| s.fields().iter().map(|f| f.name().clone()).collect())
                    .unwrap_or_default();
                if buf.len() < self.max_inline_bytes && row_count < self.threshold_rows {
                    Ok(ArrowIpcDelivery::Inline {
                        ipc_bytes: buf,
                        row_count,
                        columns,
                    })
                } else {
                    let (shm_name, byte_len, region) =
                        vertebra_db::write_shm_arrow_region_unregistered(&self.shm_name, &buf)
                            .map_err(SnowflakeError::Shm)?;
                    Ok(ArrowIpcDelivery::Shm {
                        shm_name,
                        byte_len,
                        row_count,
                        region,
                    })
                }
            }
            None => {
                let schema = Arc::new(snowflake_schema_to_arrow(&self.fallback_columns)?);
                if self.threshold_rows == 0 {
                    let (shm_name, byte_len, row_count, region) =
                        write_batches_to_shm_unregistered(&self.shm_name, &schema, &[])
                            .map_err(SnowflakeError::Shm)?;
                    Ok(ArrowIpcDelivery::Shm {
                        shm_name,
                        byte_len,
                        row_count,
                        region,
                    })
                } else {
                    let ipc_bytes = encode_empty_schema_ipc(&schema)?;
                    let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
                    Ok(ArrowIpcDelivery::Inline {
                        ipc_bytes,
                        row_count: 0,
                        columns,
                    })
                }
            }
        }
    }
}

/// Convert JSON `data` rows (`[[str | null, ...], ...]`) into an Arrow [`RecordBatch`] under `schema`.
pub fn json_rows_to_record_batch(
    schema: &SchemaRef,
    rows: &[Value],
) -> Result<RecordBatch, SnowflakeError> {
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    let num_cols = schema.fields().len();
    let num_rows = rows.len();
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(num_cols);

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let arr: ArrayRef = match field.data_type() {
            DataType::Boolean => {
                let mut b = BooleanBuilder::with_capacity(num_rows);
                for row in rows {
                    match row.as_array().and_then(|r| r.get(col_idx)) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::Bool(v)) => b.append_value(*v),
                        Some(Value::String(s)) => {
                            let parsed = matches!(
                                s.trim().to_ascii_lowercase().as_str(),
                                "true" | "1" | "t" | "yes"
                            );
                            b.append_value(parsed);
                        }
                        Some(Value::Number(n)) => b.append_value(n.as_i64().unwrap_or(0) != 0),
                        Some(other) => {
                            return Err(SnowflakeError::Codec(format!(
                                "invalid boolean cell `{other}` for column `{}`",
                                field.name()
                            )));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Int64 => {
                let mut b = Int64Builder::with_capacity(num_rows);
                for row in rows {
                    match row.as_array().and_then(|r| r.get(col_idx)) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::Number(n)) => b.append_value(n.as_i64().ok_or_else(|| {
                            SnowflakeError::Codec(format!(
                                "invalid i64 cell `{n}` for column `{}`",
                                field.name()
                            ))
                        })?),
                        Some(Value::String(s)) => {
                            let v = s.trim().parse::<i64>().map_err(|e| {
                                SnowflakeError::Codec(format!(
                                    "invalid i64 cell `{s}` for column `{}`: {e}",
                                    field.name()
                                ))
                            })?;
                            b.append_value(v);
                        }
                        Some(other) => {
                            return Err(SnowflakeError::Codec(format!(
                                "invalid i64 cell `{other}` for column `{}`",
                                field.name()
                            )));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Float64 => {
                let mut b = Float64Builder::with_capacity(num_rows);
                for row in rows {
                    match row.as_array().and_then(|r| r.get(col_idx)) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::Number(n)) => b.append_value(n.as_f64().ok_or_else(|| {
                            SnowflakeError::Codec(format!(
                                "invalid f64 cell `{n}` for column `{}`",
                                field.name()
                            ))
                        })?),
                        Some(Value::String(s)) => {
                            let v = s.trim().parse::<f64>().map_err(|e| {
                                SnowflakeError::Codec(format!(
                                    "invalid f64 cell `{s}` for column `{}`: {e}",
                                    field.name()
                                ))
                            })?;
                            b.append_value(v);
                        }
                        Some(other) => {
                            return Err(SnowflakeError::Codec(format!(
                                "invalid f64 cell `{other}` for column `{}`",
                                field.name()
                            )));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Decimal128(precision, scale) => {
                let mut b = Decimal128Builder::with_capacity(num_rows)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|e| SnowflakeError::Codec(format!("invalid decimal type: {e}")))?;
                for row in rows {
                    match row.as_array().and_then(|r| r.get(col_idx)) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::String(s)) => {
                            let val = parse_decimal128_str(s, *precision, *scale)?;
                            b.append_value(val);
                        }
                        Some(Value::Number(n)) => {
                            let val = parse_decimal128_str(&n.to_string(), *precision, *scale)?;
                            b.append_value(val);
                        }
                        Some(other) => {
                            return Err(SnowflakeError::Codec(format!(
                                "invalid decimal cell `{other}` for column `{}`",
                                field.name()
                            )));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Binary => {
                let mut b = BinaryBuilder::with_capacity(num_rows, num_rows * 16);
                for row in rows {
                    match row.as_array().and_then(|r| r.get(col_idx)) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::String(s)) => {
                            let bytes = decode_hex_or_utf8(s);
                            b.append_value(bytes);
                        }
                        Some(other) => b.append_value(other.to_string().as_bytes()),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Date32 => {
                let mut b = Date32Builder::with_capacity(num_rows);
                for row in rows {
                    match row.as_array().and_then(|r| r.get(col_idx)) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::Number(n)) => {
                            let days = n.as_i64().unwrap_or(0) as i32;
                            b.append_value(days);
                        }
                        Some(Value::String(s)) => {
                            let days = if let Ok(v) = s.trim().parse::<i32>() {
                                v
                            } else {
                                let d = NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").map_err(
                                    |e| {
                                        SnowflakeError::Codec(format!(
                                            "invalid date cell `{s}`: {e}"
                                        ))
                                    },
                                )?;
                                (d - DateTime::UNIX_EPOCH.date_naive()).num_days() as i32
                            };
                            b.append_value(days);
                        }
                        Some(other) => {
                            return Err(SnowflakeError::Codec(format!(
                                "invalid date cell `{other}`"
                            )));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                let mut b = Time64NanosecondBuilder::with_capacity(num_rows);
                for row in rows {
                    match row.as_array().and_then(|r| r.get(col_idx)) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::String(s)) => {
                            let ns = parse_snowflake_time_ns(s)?;
                            b.append_value(ns);
                        }
                        Some(Value::Number(n)) => {
                            let secs = n.as_f64().unwrap_or(0.0);
                            b.append_value((secs * 1_000_000_000.0) as i64);
                        }
                        Some(other) => {
                            return Err(SnowflakeError::Codec(format!(
                                "invalid time cell `{other}`"
                            )));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
                let mut b = TimestampNanosecondBuilder::with_capacity(num_rows);
                for row in rows {
                    match row.as_array().and_then(|r| r.get(col_idx)) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::String(s)) => {
                            let ns = parse_snowflake_timestamp_ns(s)?;
                            b.append_value(ns);
                        }
                        Some(Value::Number(n)) => {
                            let secs = n.as_f64().unwrap_or(0.0);
                            b.append_value((secs * 1_000_000_000.0) as i64);
                        }
                        Some(other) => {
                            return Err(SnowflakeError::Codec(format!(
                                "invalid timestamp cell `{other}`"
                            )));
                        }
                    }
                }
                let arr = b.finish();
                if let Some(tz_name) = tz {
                    Arc::new(arr.with_timezone(tz_name.as_ref()))
                } else {
                    Arc::new(arr)
                }
            }
            _ => {
                let mut b = StringBuilder::with_capacity(num_rows, num_rows * 16);
                for row in rows {
                    match row.as_array().and_then(|r| r.get(col_idx)) {
                        None | Some(Value::Null) => b.append_null(),
                        Some(Value::String(s)) => b.append_value(s),
                        Some(other) => b.append_value(other.to_string()),
                    }
                }
                Arc::new(b.finish())
            }
        };
        arrays.push(arr);
    }

    RecordBatch::try_new(Arc::clone(schema), arrays)
        .map_err(|e| SnowflakeError::Codec(format!("failed constructing Arrow RecordBatch: {e}")))
}

/// Write materialized `RecordBatch` slices through [`ThresholdArrowBatchWriter`] with `/vtb-sf-` prefix.
pub fn deliver_record_batches(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    threshold_rows: usize,
) -> Result<ArrowIpcDelivery, SnowflakeError> {
    let shm_name = next_snowflake_shm_name();
    let mut writer = ThresholdArrowBatchWriter::create(
        &shm_name,
        DEFAULT_SHM_INITIAL_CAPACITY,
        schema,
        threshold_rows,
    )
    .map_err(SnowflakeError::Shm)?;
    for batch in batches {
        writer.write(batch).map_err(SnowflakeError::Shm)?;
    }
    writer.finish().map_err(SnowflakeError::Shm)
}

/// Decode Arrow [`RecordBatch`] slices into tabular [`SnowflakeCellValue`] rows.
pub fn record_batches_to_rows(
    batches: &[RecordBatch],
) -> Result<Vec<Vec<SnowflakeCellValue>>, SnowflakeError> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut out = Vec::with_capacity(total_rows);
    for batch in batches {
        let unpacked =
            unpack_dictionary_batch(batch).map_err(|e| SnowflakeError::Codec(e.to_string()))?;
        let num_cols = unpacked.num_columns();
        for row_idx in 0..unpacked.num_rows() {
            let mut row = Vec::with_capacity(num_cols);
            for col_idx in 0..num_cols {
                row.push(array_cell_to_value(
                    unpacked.column(col_idx).as_ref(),
                    row_idx,
                )?);
            }
            out.push(row);
        }
    }
    Ok(out)
}

/// Decode inline JSON `data` rows using column metadata into [`SnowflakeCellValue`] rows.
pub fn json_rows_to_cells(
    schema: &[SnowflakeColumnMeta],
    rows: &[Value],
) -> Result<Vec<Vec<SnowflakeCellValue>>, SnowflakeError> {
    let mut out = Vec::with_capacity(rows.len());
    for raw_row in rows {
        let Some(arr) = raw_row.as_array() else {
            return Err(SnowflakeError::Codec(
                "Snowflake JSON result row is not an array".to_string(),
            ));
        };
        let mut row = Vec::with_capacity(arr.len());
        for (idx, val) in arr.iter().enumerate() {
            if val.is_null() {
                row.push(SnowflakeCellValue::Null);
                continue;
            }
            let type_lower = schema
                .get(idx)
                .map(|c| c.type_name.trim().to_ascii_lowercase())
                .unwrap_or_default();
            let scale = schema.get(idx).and_then(|c| c.scale).unwrap_or(0);
            let cell = match type_lower.as_str() {
                "boolean" | "bool" => match val {
                    Value::Bool(b) => SnowflakeCellValue::Bool(*b),
                    Value::String(s) => SnowflakeCellValue::Bool(matches!(
                        s.trim().to_ascii_lowercase().as_str(),
                        "true" | "1" | "t"
                    )),
                    Value::Number(n) => SnowflakeCellValue::Bool(n.as_i64().unwrap_or(0) != 0),
                    other => SnowflakeCellValue::String(other.to_string()),
                },
                "fixed" | "number" | "int" | "integer" | "bigint" if scale == 0 => match val {
                    Value::Number(n) => n
                        .as_i64()
                        .map(SnowflakeCellValue::Int64)
                        .unwrap_or_else(|| SnowflakeCellValue::String(n.to_string())),
                    Value::String(s) => s
                        .trim()
                        .parse::<i64>()
                        .map(SnowflakeCellValue::Int64)
                        .unwrap_or_else(|_| SnowflakeCellValue::String(s.clone())),
                    other => SnowflakeCellValue::String(other.to_string()),
                },
                "real" | "float" | "float4" | "float8" | "double" => match val {
                    Value::Number(n) => n
                        .as_f64()
                        .map(SnowflakeCellValue::Float64)
                        .unwrap_or_else(|| SnowflakeCellValue::String(n.to_string())),
                    Value::String(s) => s
                        .trim()
                        .parse::<f64>()
                        .map(SnowflakeCellValue::Float64)
                        .unwrap_or_else(|_| SnowflakeCellValue::String(s.clone())),
                    other => SnowflakeCellValue::String(other.to_string()),
                },
                "binary" | "varbinary" => match val {
                    Value::String(s) => SnowflakeCellValue::Bytes(decode_hex_or_utf8(s)),
                    other => SnowflakeCellValue::String(other.to_string()),
                },
                "variant" | "object" | "array" => match val {
                    Value::String(s) => SnowflakeCellValue::Json(s.clone()),
                    other => SnowflakeCellValue::Json(other.to_string()),
                },
                _ => match val {
                    Value::String(s) => SnowflakeCellValue::String(s.clone()),
                    Value::Bool(b) => SnowflakeCellValue::Bool(*b),
                    Value::Number(n) => {
                        if let Some(i) = n.as_i64() {
                            SnowflakeCellValue::Int64(i)
                        } else if let Some(f) = n.as_f64() {
                            SnowflakeCellValue::Float64(f)
                        } else {
                            SnowflakeCellValue::String(n.to_string())
                        }
                    }
                    other => SnowflakeCellValue::Json(other.to_string()),
                },
            };
            row.push(cell);
        }
        out.push(row);
    }
    Ok(out)
}

fn array_cell_to_value(
    array: &dyn Array,
    row_idx: usize,
) -> Result<SnowflakeCellValue, SnowflakeError> {
    if array.is_null(row_idx) {
        return Ok(SnowflakeCellValue::Null);
    }
    let cell = match array.data_type() {
        DataType::Null => {
            let _ = array.as_any().downcast_ref::<NullArray>();
            SnowflakeCellValue::Null
        }
        DataType::Boolean => {
            let a = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("BooleanArray");
            SnowflakeCellValue::Bool(a.value(row_idx))
        }
        DataType::Int8 => {
            let a = array
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("Int8Array");
            SnowflakeCellValue::Int64(i64::from(a.value(row_idx)))
        }
        DataType::Int16 => {
            let a = array
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("Int16Array");
            SnowflakeCellValue::Int64(i64::from(a.value(row_idx)))
        }
        DataType::Int32 => {
            let a = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32Array");
            SnowflakeCellValue::Int64(i64::from(a.value(row_idx)))
        }
        DataType::Int64 => {
            let a = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array");
            SnowflakeCellValue::Int64(a.value(row_idx))
        }
        DataType::UInt8 => {
            let a = array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .expect("UInt8Array");
            SnowflakeCellValue::Int64(i64::from(a.value(row_idx)))
        }
        DataType::UInt16 => {
            let a = array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .expect("UInt16Array");
            SnowflakeCellValue::Int64(i64::from(a.value(row_idx)))
        }
        DataType::UInt32 => {
            let a = array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .expect("UInt32Array");
            SnowflakeCellValue::Int64(i64::from(a.value(row_idx)))
        }
        DataType::UInt64 => {
            let a = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("UInt64Array");
            let v = a.value(row_idx);
            match i64::try_from(v) {
                Ok(n) => SnowflakeCellValue::Int64(n),
                Err(_) => SnowflakeCellValue::String(v.to_string()),
            }
        }
        DataType::Float32 => {
            let a = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("Float32Array");
            SnowflakeCellValue::Float64(f64::from(a.value(row_idx)))
        }
        DataType::Float64 => {
            let a = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("Float64Array");
            SnowflakeCellValue::Float64(a.value(row_idx))
        }
        DataType::Utf8 => {
            let a = array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("StringArray");
            SnowflakeCellValue::String(a.value(row_idx).to_string())
        }
        DataType::LargeUtf8 => {
            let a = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeStringArray");
            SnowflakeCellValue::String(a.value(row_idx).to_string())
        }
        DataType::Binary => {
            let a = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("BinaryArray");
            SnowflakeCellValue::Bytes(a.value(row_idx).to_vec())
        }
        DataType::LargeBinary => {
            let a = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .expect("LargeBinaryArray");
            SnowflakeCellValue::Bytes(a.value(row_idx).to_vec())
        }
        DataType::FixedSizeBinary(_) => {
            let a = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .expect("FixedSizeBinaryArray");
            SnowflakeCellValue::Bytes(a.value(row_idx).to_vec())
        }
        DataType::Decimal128(_, _) => {
            let a = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128Array");
            SnowflakeCellValue::String(a.value_as_string(row_idx))
        }
        DataType::Decimal256(_, _) => {
            let a = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .expect("Decimal256Array");
            SnowflakeCellValue::String(a.value_as_string(row_idx))
        }
        DataType::Date32 => {
            let a = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("Date32Array");
            let d = DateTime::UNIX_EPOCH.date_naive()
                + chrono::Duration::days(i64::from(a.value(row_idx)));
            SnowflakeCellValue::String(d.format("%Y-%m-%d").to_string())
        }
        DataType::Date64 => {
            let a = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .expect("Date64Array");
            let ms = a.value(row_idx);
            let dt = DateTime::from_timestamp_millis(ms)
                .map(|d| d.date_naive().format("%Y-%m-%d").to_string())
                .unwrap_or_else(|| ms.to_string());
            SnowflakeCellValue::String(dt)
        }
        DataType::Time32(TimeUnit::Second) => {
            let a = array
                .as_any()
                .downcast_ref::<Time32SecondArray>()
                .expect("Time32SecondArray");
            SnowflakeCellValue::Int64(i64::from(a.value(row_idx)))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let a = array
                .as_any()
                .downcast_ref::<Time32MillisecondArray>()
                .expect("Time32MillisecondArray");
            SnowflakeCellValue::Int64(i64::from(a.value(row_idx)))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let a = array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .expect("Time64MicrosecondArray");
            SnowflakeCellValue::Int64(a.value(row_idx))
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let a = array
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .expect("Time64NanosecondArray");
            SnowflakeCellValue::Int64(a.value(row_idx))
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .expect("TimestampSecondArray");
            SnowflakeCellValue::String(format_timestamp_ns(
                a.value(row_idx).saturating_mul(1_000_000_000),
            ))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .expect("TimestampMillisecondArray");
            SnowflakeCellValue::String(format_timestamp_ns(
                a.value(row_idx).saturating_mul(1_000_000),
            ))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .expect("TimestampMicrosecondArray");
            SnowflakeCellValue::String(format_timestamp_ns(a.value(row_idx).saturating_mul(1_000)))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("TimestampNanosecondArray");
            SnowflakeCellValue::String(format_timestamp_ns(a.value(row_idx)))
        }
        other => SnowflakeCellValue::String(format!("<{other:?}>")),
    };
    Ok(cell)
}

fn format_timestamp_ns(ns: i64) -> String {
    let dt = DateTime::from_timestamp_nanos(ns);
    dt.to_rfc3339()
}

fn decode_hex_or_utf8(raw: &str) -> Vec<u8> {
    let trimmed = raw.trim();
    if trimmed.len().is_multiple_of(2) && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut out = Vec::with_capacity(trimmed.len() / 2);
        let bytes = trimmed.as_bytes();
        for pair in bytes.as_chunks::<2>().0 {
            let hi = (pair[0] as char).to_digit(16).unwrap_or(0) as u8;
            let lo = (pair[1] as char).to_digit(16).unwrap_or(0) as u8;
            out.push((hi << 4) | lo);
        }
        return out;
    }
    trimmed.as_bytes().to_vec()
}

fn parse_decimal128_str(raw: &str, precision: u8, scale: i8) -> Result<i128, SnowflakeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.is_ascii() {
        return Err(SnowflakeError::Codec(format!(
            "invalid DECIMAL string `{raw}`"
        )));
    }
    let (neg, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };
    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((i, f)) => (i, f),
        None => (unsigned, ""),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(SnowflakeError::Codec(format!(
            "invalid DECIMAL string `{raw}`"
        )));
    }
    let mut combined = String::with_capacity(int_part.len() + frac_part.len() + 8);
    if scale >= 0 {
        combined.push_str(int_part);
        let target = scale as usize;
        if frac_part.len() > target {
            combined.push_str(&frac_part[..target]);
        } else {
            combined.push_str(frac_part);
            for _ in frac_part.len()..target {
                combined.push('0');
            }
        }
    } else {
        let shift = usize::from(scale.unsigned_abs());
        if int_part.len() > shift {
            combined.push_str(&int_part[..int_part.len() - shift]);
        }
    }
    let sig = combined.trim_start_matches('0');
    if sig.len() > usize::from(precision) {
        return Err(SnowflakeError::Codec(format!(
            "DECIMAL `{raw}` exceeds precision {precision}"
        )));
    }
    let abs = if sig.is_empty() {
        0_i128
    } else {
        sig.parse::<i128>()
            .map_err(|e| SnowflakeError::Codec(format!("invalid DECIMAL `{raw}`: {e}")))?
    };
    Ok(if neg { -abs } else { abs })
}

fn parse_snowflake_time_ns(raw: &str) -> Result<i64, SnowflakeError> {
    let trimmed = raw.trim();
    if let Ok(t) = NaiveTime::parse_from_str(trimmed, "%H:%M:%S%.f") {
        let secs = i64::from(t.num_seconds_from_midnight());
        return Ok(secs
            .saturating_mul(1_000_000_000)
            .saturating_add(i64::from(t.nanosecond())));
    }
    let (sec_str, frac_str) = match trimmed.split_once('.') {
        Some((s, f)) => (s, f),
        None => (trimmed, ""),
    };
    let secs = sec_str
        .parse::<i64>()
        .map_err(|e| SnowflakeError::Codec(format!("invalid time `{raw}`: {e}")))?;
    let mut frac_padded = frac_str.chars().take(9).collect::<String>();
    while frac_padded.len() < 9 {
        frac_padded.push('0');
    }
    let nanos = frac_padded.parse::<i64>().unwrap_or(0);
    Ok(secs.saturating_mul(1_000_000_000).saturating_add(nanos))
}

fn parse_snowflake_timestamp_ns(raw: &str) -> Result<i64, SnowflakeError> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return dt.timestamp_nanos_opt().ok_or_else(|| {
            SnowflakeError::Codec(format!("timestamp `{raw}` out of nanosecond range"))
        });
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return ndt.and_utc().timestamp_nanos_opt().ok_or_else(|| {
                SnowflakeError::Codec(format!("timestamp `{raw}` out of nanosecond range"))
            });
        }
    }
    let first = trimmed.split_whitespace().next().unwrap_or(trimmed);
    if first.is_empty() || !first.is_ascii() {
        return Err(SnowflakeError::Codec(format!("invalid timestamp `{raw}`")));
    }
    let (is_negative, unsigned) = if let Some(rest) = first.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = first.strip_prefix('+') {
        (false, rest)
    } else {
        (false, first)
    };
    let (sec_str, frac_str) = match unsigned.split_once('.') {
        Some((s, f)) => (s, f),
        None => (unsigned, ""),
    };
    if !frac_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(SnowflakeError::Codec(format!("invalid timestamp `{raw}`")));
    }
    let abs_secs = sec_str
        .parse::<i64>()
        .map_err(|e| SnowflakeError::Codec(format!("invalid timestamp `{raw}`: {e}")))?;
    let mut frac_padded = frac_str.chars().take(9).collect::<String>();
    while frac_padded.len() < 9 {
        frac_padded.push('0');
    }
    let nanos = frac_padded
        .parse::<i64>()
        .map_err(|e| SnowflakeError::Codec(format!("invalid timestamp `{raw}`: {e}")))?;
    let abs_total = abs_secs
        .checked_mul(1_000_000_000)
        .and_then(|v| v.checked_add(nanos))
        .ok_or_else(|| SnowflakeError::Codec(format!("timestamp `{raw}` out of range")))?;
    if is_negative {
        abs_total
            .checked_neg()
            .ok_or_else(|| SnowflakeError::Codec(format!("timestamp `{raw}` out of range")))
    } else {
        Ok(abs_total)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Write as _};

    use arrow_array::{Int64Array, StringArray};
    use arrow_ipc::reader::StreamReader;
    use flate2::Compression;
    use flate2::write::GzEncoder;

    use super::*;

    fn encode_batch_ipc(batch: &RecordBatch) -> Vec<u8> {
        let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).expect("writer");
        writer.write(batch).expect("write");
        writer.finish().expect("finish");
        writer.into_inner().expect("inner")
    }

    fn compress_gzip(raw: &[u8]) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(raw).expect("gzip write");
        enc.finish().expect("gzip finish")
    }

    fn compress_zstd(raw: &[u8]) -> Vec<u8> {
        zstd::stream::encode_all(raw, 1).expect("zstd encode")
    }

    #[test]
    fn decompress_gzip_and_zstd_enforce_bounds_and_reject_corrupt_streams() {
        let payload = b"snowflake arrow ipc payload repeated repeated repeated repeated";
        let gz = compress_gzip(payload);
        let zst = compress_zstd(payload);

        assert_eq!(
            decompress_arrow_chunk(&gz, ChunkCompression::Gzip, 1024).unwrap(),
            payload
        );
        assert_eq!(
            decompress_arrow_chunk(&zst, ChunkCompression::Zstd, 1024).unwrap(),
            payload
        );
        assert_eq!(ChunkCompression::detect(None, &gz), ChunkCompression::Gzip);
        assert_eq!(ChunkCompression::detect(None, &zst), ChunkCompression::Zstd);

        // Exceeds limit
        assert!(matches!(
            decompress_arrow_chunk(&gz, ChunkCompression::Gzip, 10),
            Err(SnowflakeError::Codec(_))
        ));
        assert!(matches!(
            decompress_arrow_chunk(&zst, ChunkCompression::Zstd, 10),
            Err(SnowflakeError::Codec(_))
        ));

        // Truncated / empty
        assert!(matches!(
            decompress_arrow_chunk(&gz[..gz.len() - 4], ChunkCompression::Gzip, 1024),
            Err(SnowflakeError::Codec(_))
        ));
        assert!(matches!(
            decompress_arrow_chunk(&zst[..zst.len() - 4], ChunkCompression::Zstd, 1024),
            Err(SnowflakeError::Codec(_))
        ));
        assert!(matches!(
            decompress_arrow_chunk(&[], ChunkCompression::Gzip, 1024),
            Err(SnowflakeError::Codec(_))
        ));
    }

    #[test]
    fn maps_all_snowflake_column_types_to_arrow_schema() {
        let cols = vec![
            SnowflakeColumnMeta {
                name: "i".into(),
                type_name: "fixed".into(),
                scale: Some(0),
                precision: Some(18),
                length: None,
                byte_length: None,
                nullable: false,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "dec".into(),
                type_name: "fixed".into(),
                scale: Some(2),
                precision: Some(12),
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "big".into(),
                type_name: "fixed".into(),
                scale: Some(0),
                precision: Some(38),
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "r".into(),
                type_name: "real".into(),
                scale: None,
                precision: None,
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "b".into(),
                type_name: "boolean".into(),
                scale: None,
                precision: None,
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "t".into(),
                type_name: "text".into(),
                scale: None,
                precision: None,
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "bin".into(),
                type_name: "binary".into(),
                scale: None,
                precision: None,
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "d".into(),
                type_name: "date".into(),
                scale: None,
                precision: None,
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "tm".into(),
                type_name: "time".into(),
                scale: None,
                precision: None,
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "ntz".into(),
                type_name: "timestamp_ntz".into(),
                scale: None,
                precision: None,
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "ltz".into(),
                type_name: "timestamp_ltz".into(),
                scale: None,
                precision: None,
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
            SnowflakeColumnMeta {
                name: "v".into(),
                type_name: "variant".into(),
                scale: None,
                precision: None,
                length: None,
                byte_length: None,
                nullable: true,
                database: None,
                schema: None,
                table: None,
            },
        ];

        let schema = snowflake_schema_to_arrow(&cols).expect("schema");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Decimal128(12, 2));
        assert_eq!(schema.field(2).data_type(), &DataType::Decimal128(38, 0));
        assert_eq!(schema.field(3).data_type(), &DataType::Float64);
        assert_eq!(schema.field(4).data_type(), &DataType::Boolean);
        assert_eq!(schema.field(5).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(6).data_type(), &DataType::Binary);
        assert_eq!(schema.field(7).data_type(), &DataType::Date32);
        assert_eq!(
            schema.field(8).data_type(),
            &DataType::Time64(TimeUnit::Nanosecond)
        );
        assert_eq!(
            schema.field(9).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        assert_eq!(
            schema.field(10).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        );
        assert_eq!(schema.field(11).data_type(), &DataType::Utf8);
    }

    #[test]
    fn shm_stream_delivers_inline_below_threshold_and_vtbarrow_shm_above() {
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
        .unwrap();
        let b2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![3, 4])),
                Arc::new(StringArray::from(vec![Some("c"), Some("d")])),
            ],
        )
        .unwrap();
        let ipc1 = encode_batch_ipc(&b1);
        let ipc2 = encode_batch_ipc(&b2);

        // Below threshold -> Inline
        let mut inline_stream =
            SnowflakeArrowShmStream::new(&[], 10, DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES);
        inline_stream
            .append_chunk(&compress_gzip(&ipc1), Some("gzip"))
            .unwrap();
        let delivery = inline_stream.finish().unwrap();
        match delivery {
            ArrowIpcDelivery::Inline {
                ipc_bytes,
                row_count,
                columns,
            } => {
                assert_eq!(row_count, 2);
                assert_eq!(columns, vec!["id", "name"]);
                let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None).unwrap();
                let rows: usize = reader.map(|r| r.unwrap().num_rows()).sum();
                assert_eq!(rows, 2);
            }
            other => panic!("expected Inline delivery, got {other:?}"),
        }

        // Above threshold -> Shm (/vtb-sf-*)
        let mut shm_stream =
            SnowflakeArrowShmStream::new(&[], 3, DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES);
        shm_stream
            .append_chunk(&compress_gzip(&ipc1), Some("gzip"))
            .unwrap();
        shm_stream
            .append_chunk(&compress_zstd(&ipc2), Some("zstd"))
            .unwrap();
        let shm_delivery = shm_stream.finish().unwrap();
        match shm_delivery {
            ArrowIpcDelivery::Shm {
                shm_name,
                byte_len,
                row_count,
                region,
            } => {
                assert!(shm_name.starts_with("/vtb-sf-"));
                assert_eq!(row_count, 4);
                // SAFETY: Exclusive immutable read of finalized SHM region in test.
                let slice = unsafe { region.as_slice() };
                let hdr = vertebra_db::ShmArrowFrameHeader::from_slice(&slice[..16]).unwrap();
                assert_eq!(hdr.byte_len as usize, byte_len);
                let reader =
                    StreamReader::try_new(Cursor::new(&slice[16..16 + byte_len]), None).unwrap();
                let rows: usize = reader.map(|r| r.unwrap().num_rows()).sum();
                assert_eq!(rows, 4);
            }
            other => panic!("expected Shm delivery, got {other:?}"),
        }
    }

    #[test]
    fn decimal128_negative_scale_non_ascii_and_negative_timestamps() {
        assert_eq!(parse_decimal128_str("12300", 10, -2).unwrap(), 123);
        assert_eq!(parse_decimal128_str("-4500", 10, -2).unwrap(), -45);
        assert_eq!(parse_decimal128_str("99", 10, -3).unwrap(), 0);
        assert!(matches!(
            parse_decimal128_str("1.é2", 10, 2),
            Err(SnowflakeError::Codec(_))
        ));

        assert_eq!(
            parse_snowflake_timestamp_ns("-0.5").unwrap(),
            -500_000_000_i64
        );
        assert_eq!(
            parse_snowflake_timestamp_ns("-1.5").unwrap(),
            -1_500_000_000_i64
        );
        assert_eq!(
            parse_snowflake_timestamp_ns("1.25").unwrap(),
            1_250_000_000_i64
        );
    }

    #[test]
    fn schema_compatibility_checks_names_and_nullability() {
        let non_null = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let nullable = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let renamed = Schema::new(vec![Field::new("other", DataType::Int64, false)]);

        assert!(!schemas_compatible(&non_null, &nullable));
        assert!(!schemas_compatible(&non_null, &renamed));
        assert!(schemas_compatible_for_splice(&nullable, &non_null));
        assert!(!schemas_compatible_for_splice(&non_null, &nullable));
        assert!(!schemas_compatible_for_splice(&nullable, &renamed));
    }
}
