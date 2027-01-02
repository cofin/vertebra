//! Pure-Rust streaming Arrow-to-wire transcoder across JSON, MessagePack, and Arrow IPC formats.
//!
//! Compiles under `--no-default-features --features arrow-ffi` with zero `pyo3` dependencies.

use std::borrow::Cow;
use std::fmt::Write as _;

use arrow_array::timezone::Tz;
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, FixedSizeListArray, Float16Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, RecordBatch, RecordBatchReader, StringArray, StringViewArray,
    StructArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use uuid::Uuid;

use crate::arrow_stream::{ArrowStreamSource, ArrowStreamSourceExt};
use crate::civil::{days_from_civil, format_iso_date, format_iso_timestamp_us};
use crate::wire_encode::{
    WireCell, WireCellSink, WireOutputFormat, check_mp_len, stream_json_to_msgpack,
    write_json_cell, write_mp_array_hdr, write_mp_bin, write_mp_f64, write_mp_i64,
    write_mp_map_hdr, write_mp_str, write_mp_u64,
};

/// Default bounded chunk size (`64 KiB`) emitted by [`ArrowWireTranscoder`].
pub const DEFAULT_WIRE_CHUNK_BYTES: usize = 64 * 1024;

const MIN_CHRONO_DATE_DAYS: i64 = days_from_civil(-262_143, 1, 1);
const MAX_CHRONO_DATE_DAYS: i64 = days_from_civil(262_142, 12, 31);

/// JSON envelope wrapper for [`ArrowWireFormat::EnvelopedJson`].
///
/// Output takes the form `<prefix>[<rows>]<suffix>`, inserting `,"<count_field>":<rows_written>`
/// immediately before `<suffix>` when `count_field` is `Some`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonEnvelope {
    pub prefix: Cow<'static, str>,
    pub suffix: Cow<'static, str>,
    pub count_field: Option<Cow<'static, str>>,
}

/// Wire framing format produced by [`ArrowWireTranscoder`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArrowWireFormat {
    /// Standard JSON array of row objects (`[{...},{...}]`).
    JsonArray,
    /// Newline-delimited JSON objects (`{...}\n{...}\n`).
    NdJson,
    /// JSON array wrapped inside a caller-defined object envelope with optional row count field.
    EnvelopedJson(JsonEnvelope),
    /// Known-length MessagePack array of row maps (validates exact row count against `expected_rows`).
    MsgPackArray { expected_rows: u32 },
    /// Unframed stream of concatenated MessagePack row maps (one map per row).
    MsgPackStream,
    /// Arrow IPC stream (`Schema` + `RecordBatch*` + 8-byte EOS marker).
    ArrowIpcStream,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleState {
    Initial,
    Streaming,
    Finished,
}

enum WireTz {
    Naive,
    FixedOffset(i32),
    Iana(Tz),
}

enum WireColumn<'a> {
    Null,
    Boolean(&'a BooleanArray),
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Float16(&'a Float16Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    FixedSizeBinary(&'a FixedSizeBinaryArray),
    Decimal128(&'a Decimal128Array),
    Decimal256(&'a Decimal256Array),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    TimestampSecond(&'a TimestampSecondArray, WireTz),
    TimestampMillisecond(&'a TimestampMillisecondArray, WireTz),
    TimestampMicrosecond(&'a TimestampMicrosecondArray, WireTz),
    TimestampNanosecond(&'a TimestampNanosecondArray, WireTz),
    List(&'a ListArray, Box<WireColumn<'a>>),
    LargeList(&'a LargeListArray, Box<WireColumn<'a>>),
    FixedSizeList(&'a FixedSizeListArray, Box<WireColumn<'a>>),
    Struct {
        array: &'a StructArray,
        fields: Vec<(&'a str, WireColumn<'a>)>,
    },
    Unsupported(&'a dyn Array),
}

/// Parse a strict ASCII `[+-]HH:MM`, `[+-]HHMM`, or `[+-]HH` timezone offset into seconds.
#[must_use]
pub fn parse_fixed_offset_secs(tz: &str) -> Option<i32> {
    let (sign, rest) = match tz.as_bytes() {
        [b'+', rest @ ..] => (1i32, rest),
        [b'-', rest @ ..] => (-1i32, rest),
        _ => return None,
    };
    let (h0, h1, m0, m1) = match rest {
        [h0, h1, b':', m0, m1] | [h0, h1, m0, m1] => (*h0, *h1, *m0, *m1),
        [h0, h1] => (*h0, *h1, b'0', b'0'),
        _ => return None,
    };
    if !(h0.is_ascii_digit() && h1.is_ascii_digit() && m0.is_ascii_digit() && m1.is_ascii_digit()) {
        return None;
    }
    let hh = i32::from((h0 - b'0') * 10 + (h1 - b'0'));
    let mm = i32::from((m0 - b'0') * 10 + (m1 - b'0'));
    if hh >= 24 || mm >= 60 {
        return None;
    }
    Some(sign * (hh * 3_600 + mm * 60))
}

fn parse_wire_tz(zone: Option<&str>, has_non_null: bool) -> Result<WireTz, String> {
    let Some(z) = zone else {
        return Ok(WireTz::Naive);
    };
    if !has_non_null {
        return Ok(WireTz::Naive);
    }
    if z.eq_ignore_ascii_case("UTC") || matches!(z, "Z" | "+00:00" | "+0000" | "-00:00" | "-0000") {
        return Ok(WireTz::FixedOffset(0));
    }
    if z.starts_with(['+', '-']) {
        return parse_fixed_offset_secs(z)
            .map(WireTz::FixedOffset)
            .ok_or_else(|| format!("Invalid Arrow timezone {z}"));
    }
    let tz: Tz = z
        .parse()
        .map_err(|_| format!("Invalid Arrow timezone {z}"))?;
    Ok(WireTz::Iana(tz))
}

impl<'a> WireColumn<'a> {
    fn try_new(array: &'a dyn Array) -> Result<Self, String> {
        macro_rules! downcast {
            ($ty:ty) => {
                array
                    .as_any()
                    .downcast_ref::<$ty>()
                    .ok_or("Arrow array does not match its schema")?
            };
        }
        let has_non_null = array.null_count() < array.len();
        match array.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Boolean => Ok(Self::Boolean(downcast!(BooleanArray))),
            DataType::Int8 => Ok(Self::Int8(downcast!(Int8Array))),
            DataType::Int16 => Ok(Self::Int16(downcast!(Int16Array))),
            DataType::Int32 => Ok(Self::Int32(downcast!(Int32Array))),
            DataType::Int64 => Ok(Self::Int64(downcast!(Int64Array))),
            DataType::UInt8 => Ok(Self::UInt8(downcast!(UInt8Array))),
            DataType::UInt16 => Ok(Self::UInt16(downcast!(UInt16Array))),
            DataType::UInt32 => Ok(Self::UInt32(downcast!(UInt32Array))),
            DataType::UInt64 => Ok(Self::UInt64(downcast!(UInt64Array))),
            DataType::Float16 => Ok(Self::Float16(downcast!(Float16Array))),
            DataType::Float32 => Ok(Self::Float32(downcast!(Float32Array))),
            DataType::Float64 => Ok(Self::Float64(downcast!(Float64Array))),
            DataType::Utf8 => Ok(Self::Utf8(downcast!(StringArray))),
            DataType::LargeUtf8 => Ok(Self::LargeUtf8(downcast!(LargeStringArray))),
            DataType::Utf8View => Ok(Self::Utf8View(downcast!(StringViewArray))),
            DataType::Binary => Ok(Self::Binary(downcast!(BinaryArray))),
            DataType::LargeBinary => Ok(Self::LargeBinary(downcast!(LargeBinaryArray))),
            DataType::BinaryView => Ok(Self::BinaryView(downcast!(BinaryViewArray))),
            DataType::FixedSizeBinary(_) => {
                Ok(Self::FixedSizeBinary(downcast!(FixedSizeBinaryArray)))
            }
            DataType::Decimal128(..) => Ok(Self::Decimal128(downcast!(Decimal128Array))),
            DataType::Decimal256(..) => Ok(Self::Decimal256(downcast!(Decimal256Array))),
            DataType::Date32 => Ok(Self::Date32(downcast!(Date32Array))),
            DataType::Date64 => Ok(Self::Date64(downcast!(Date64Array))),
            DataType::Timestamp(TimeUnit::Second, zone) => Ok(Self::TimestampSecond(
                downcast!(TimestampSecondArray),
                parse_wire_tz(zone.as_deref(), has_non_null)?,
            )),
            DataType::Timestamp(TimeUnit::Millisecond, zone) => Ok(Self::TimestampMillisecond(
                downcast!(TimestampMillisecondArray),
                parse_wire_tz(zone.as_deref(), has_non_null)?,
            )),
            DataType::Timestamp(TimeUnit::Microsecond, zone) => Ok(Self::TimestampMicrosecond(
                downcast!(TimestampMicrosecondArray),
                parse_wire_tz(zone.as_deref(), has_non_null)?,
            )),
            DataType::Timestamp(TimeUnit::Nanosecond, zone) => Ok(Self::TimestampNanosecond(
                downcast!(TimestampNanosecondArray),
                parse_wire_tz(zone.as_deref(), has_non_null)?,
            )),
            DataType::List(_) => {
                let col = downcast!(ListArray);
                Ok(Self::List(
                    col,
                    Box::new(Self::try_new(col.values().as_ref())?),
                ))
            }
            DataType::LargeList(_) => {
                let col = downcast!(LargeListArray);
                Ok(Self::LargeList(
                    col,
                    Box::new(Self::try_new(col.values().as_ref())?),
                ))
            }
            DataType::FixedSizeList(..) => {
                let col = downcast!(FixedSizeListArray);
                Ok(Self::FixedSizeList(
                    col,
                    Box::new(Self::try_new(col.values().as_ref())?),
                ))
            }
            DataType::Struct(_) => {
                let col = downcast!(StructArray);
                let mut fields = Vec::with_capacity(col.num_columns());
                for (field, child) in col.fields().iter().zip(col.columns().iter()) {
                    fields.push((field.name().as_str(), Self::try_new(child.as_ref())?));
                }
                Ok(Self::Struct { array: col, fields })
            }
            _ => Ok(Self::Unsupported(array)),
        }
    }
}

struct NestedJsonSink<'a>(&'a mut Vec<u8>);

impl WireCellSink for NestedJsonSink<'_> {
    #[inline]
    fn write_cell(&mut self, _col_idx: usize, cell: WireCell<'_>) -> Result<(), String> {
        write_json_cell(self.0, cell)
    }
}

struct PrecomputedKeys {
    bytes: Vec<u8>,
    ranges: Vec<(usize, usize)>,
}

impl PrecomputedKeys {
    fn json(schema: &SchemaRef) -> Result<Self, String> {
        let col_count = schema.fields().len();
        let mut bytes = Vec::with_capacity(col_count.saturating_mul(16));
        let mut ranges = Vec::with_capacity(col_count);
        for (i, field) in schema.fields().iter().enumerate() {
            let start = bytes.len();
            if i != 0 {
                bytes.push(b',');
            }
            write_json_cell(&mut bytes, WireCell::Str(field.name()))?;
            bytes.push(b':');
            ranges.push((start, bytes.len()));
        }
        Ok(Self { bytes, ranges })
    }

    fn msgpack(schema: &SchemaRef) -> Result<Self, String> {
        let col_count = schema.fields().len();
        check_mp_len(col_count)?;
        let mut bytes = Vec::with_capacity(col_count.saturating_mul(16));
        let mut ranges = Vec::with_capacity(col_count);
        for field in schema.fields() {
            let name = field.name();
            check_mp_len(name.len())?;
            let start = bytes.len();
            write_mp_str(&mut bytes, name);
            ranges.push((start, bytes.len()));
        }
        Ok(Self { bytes, ranges })
    }

    #[inline]
    fn slice(&self, col_idx: usize) -> &[u8] {
        let (start, end) = self.ranges[col_idx];
        &self.bytes[start..end]
    }
}

struct JsonStreamRowSink<'a> {
    out: &'a mut Vec<u8>,
    keys: &'a PrecomputedKeys,
}

impl WireCellSink for JsonStreamRowSink<'_> {
    #[inline]
    fn write_cell(&mut self, col_idx: usize, cell: WireCell<'_>) -> Result<(), String> {
        self.out.extend_from_slice(self.keys.slice(col_idx));
        write_json_cell(self.out, cell)
    }
}

struct MsgPackStreamRowSink<'a> {
    out: &'a mut Vec<u8>,
    keys: &'a PrecomputedKeys,
}

impl WireCellSink for MsgPackStreamRowSink<'_> {
    #[inline]
    fn write_cell(&mut self, col_idx: usize, cell: WireCell<'_>) -> Result<(), String> {
        self.out.extend_from_slice(self.keys.slice(col_idx));
        match cell {
            WireCell::Null => self.out.push(0xc0),
            WireCell::Bool(value) => self.out.push(if value { 0xc3 } else { 0xc2 }),
            WireCell::I64(value) => write_mp_i64(self.out, value),
            WireCell::U64(value) => write_mp_u64(self.out, value),
            WireCell::F64(value) => write_mp_f64(self.out, value),
            WireCell::Str(text) | WireCell::DateIso(text) | WireCell::DecimalStr(text) => {
                check_mp_len(text.len())?;
                write_mp_str(self.out, text);
            }
            WireCell::Bytes(data) => {
                check_mp_len(data.len())?;
                write_mp_bin(self.out, data);
            }
            WireCell::Uuid(bytes) => {
                let uuid = Uuid::from_bytes(bytes).hyphenated();
                write_mp_str(self.out, uuid.encode_lower(&mut [0; 36]));
            }
            WireCell::RawJson(raw) | WireCell::JsonText(raw) => {
                check_mp_len(raw.len())?;
                stream_json_to_msgpack(self.out, raw)?;
            }
        }
        Ok(())
    }
}

/// Streaming pure-Rust Arrow-to-wire transcoder with bounded chunk output.
pub struct ArrowWireTranscoder {
    schema: SchemaRef,
    format: ArrowWireFormat,
    chunk_limit: usize,
    state: LifecycleState,
    rows_written: u64,
    keys: PrecomputedKeys,
    buf: Vec<u8>,
    ipc_writer: Option<StreamWriter<Vec<u8>>>,
}

impl ArrowWireTranscoder {
    /// Construct a new transcoder for `schema` emitting bounded chunks of at most `chunk_limit` bytes.
    pub fn new(
        schema: SchemaRef,
        format: ArrowWireFormat,
        chunk_limit: usize,
    ) -> Result<Self, String> {
        if chunk_limit == 0 {
            return Err("ArrowWireTranscoder chunk_limit must be greater than zero".to_owned());
        }
        let keys = match &format {
            ArrowWireFormat::JsonArray
            | ArrowWireFormat::NdJson
            | ArrowWireFormat::EnvelopedJson(_) => PrecomputedKeys::json(&schema)?,
            ArrowWireFormat::MsgPackArray { .. } | ArrowWireFormat::MsgPackStream => {
                PrecomputedKeys::msgpack(&schema)?
            }
            ArrowWireFormat::ArrowIpcStream => PrecomputedKeys {
                bytes: Vec::new(),
                ranges: Vec::new(),
            },
        };
        let initial_cap = if matches!(format, ArrowWireFormat::ArrowIpcStream) {
            0
        } else {
            chunk_limit.min(DEFAULT_WIRE_CHUNK_BYTES)
        };
        Ok(Self {
            schema,
            format,
            chunk_limit,
            state: LifecycleState::Initial,
            rows_written: 0,
            keys,
            buf: Vec::with_capacity(initial_cap),
            ipc_writer: None,
        })
    }

    /// Return the total number of rows transcoded so far.
    #[must_use]
    pub fn rows_written(&self) -> u64 {
        self.rows_written
    }

    /// Emit the wire header (opening bracket, envelope prefix, MessagePack array header, or Arrow IPC Schema).
    pub fn write_head<F>(&mut self, on_chunk: &mut F) -> Result<(), String>
    where
        F: FnMut(&[u8]) -> Result<(), String>,
    {
        match self.state {
            LifecycleState::Initial => {}
            LifecycleState::Streaming => {
                return Err("ArrowWireTranscoder::write_head already called".to_owned());
            }
            LifecycleState::Finished => {
                return Err("ArrowWireTranscoder::write_head called after write_tail".to_owned());
            }
        }
        match &self.format {
            ArrowWireFormat::JsonArray => {
                self.buf.push(b'[');
            }
            ArrowWireFormat::NdJson | ArrowWireFormat::MsgPackStream => {}
            ArrowWireFormat::EnvelopedJson(env) => {
                self.buf.extend_from_slice(env.prefix.as_bytes());
                self.buf.push(b'[');
            }
            ArrowWireFormat::MsgPackArray { expected_rows } => {
                write_mp_array_hdr(&mut self.buf, *expected_rows as usize);
            }
            ArrowWireFormat::ArrowIpcStream => {
                let mut writer = StreamWriter::try_new(Vec::new(), self.schema.as_ref())
                    .map_err(|e| format!("failed to initialize Arrow IPC stream writer: {e}"))?;
                drain_vec_chunks(writer.get_mut(), self.chunk_limit, on_chunk)?;
                self.ipc_writer = Some(writer);
            }
        }
        self.state = LifecycleState::Streaming;
        if self.buf.len() >= self.chunk_limit {
            self.flush_buf(on_chunk)?;
        }
        Ok(())
    }

    /// Transcode one [`RecordBatch`], validating schema compatibility and flushing bounded chunks.
    pub fn write_batch<F>(&mut self, batch: &RecordBatch, on_chunk: &mut F) -> Result<(), String>
    where
        F: FnMut(&[u8]) -> Result<(), String>,
    {
        match self.state {
            LifecycleState::Initial => {
                return Err("ArrowWireTranscoder::write_batch called before write_head".to_owned());
            }
            LifecycleState::Streaming => {}
            LifecycleState::Finished => {
                return Err("ArrowWireTranscoder::write_batch called after write_tail".to_owned());
            }
        }
        self.validate_batch_schema(batch)?;

        let num_rows = batch.num_rows();
        if let ArrowWireFormat::ArrowIpcStream = &self.format {
            let writer = self
                .ipc_writer
                .as_mut()
                .ok_or_else(|| "ArrowIpcStream writer is not initialized".to_owned())?;
            writer
                .write(batch)
                .map_err(|e| format!("failed to write Arrow IPC batch: {e}"))?;
            self.rows_written = self
                .rows_written
                .checked_add(num_rows as u64)
                .ok_or_else(|| "Arrow row count overflow".to_owned())?;
            drain_vec_chunks(writer.get_mut(), self.chunk_limit, on_chunk)?;
            return Ok(());
        }

        if num_rows == 0 {
            return Ok(());
        }

        let next_total = self
            .rows_written
            .checked_add(num_rows as u64)
            .ok_or_else(|| "Arrow row count overflow".to_owned())?;
        if let ArrowWireFormat::MsgPackArray { expected_rows } = self.format
            && next_total > u64::from(expected_rows)
        {
            return Err(format!(
                "MsgPackArray row count {next_total} exceeds expected_rows {expected_rows}"
            ));
        }

        let mut cols = Vec::with_capacity(batch.num_columns());
        for array in batch.columns() {
            cols.push(WireColumn::try_new(array.as_ref())?);
        }

        let col_count = cols.len();
        for row in 0..num_rows {
            let row_start = self.buf.len();
            let row_res: Result<(), String> = match &self.format {
                ArrowWireFormat::JsonArray | ArrowWireFormat::EnvelopedJson(_) => {
                    if self.rows_written > 0 {
                        self.buf.push(b',');
                    }
                    self.buf.push(b'{');
                    let mut sink = JsonStreamRowSink {
                        out: &mut self.buf,
                        keys: &self.keys,
                    };
                    let mut res = Ok(());
                    for (col_idx, col) in cols.iter().enumerate() {
                        if let Err(err) = write_wire_cell(col, row, col_idx, &mut sink) {
                            res = Err(err);
                            break;
                        }
                    }
                    if res.is_ok() {
                        self.buf.push(b'}');
                    }
                    res
                }
                ArrowWireFormat::NdJson => {
                    self.buf.push(b'{');
                    let mut sink = JsonStreamRowSink {
                        out: &mut self.buf,
                        keys: &self.keys,
                    };
                    let mut res = Ok(());
                    for (col_idx, col) in cols.iter().enumerate() {
                        if let Err(err) = write_wire_cell(col, row, col_idx, &mut sink) {
                            res = Err(err);
                            break;
                        }
                    }
                    if res.is_ok() {
                        self.buf.extend_from_slice(b"}\n");
                    }
                    res
                }
                ArrowWireFormat::MsgPackArray { .. } | ArrowWireFormat::MsgPackStream => {
                    write_mp_map_hdr(&mut self.buf, col_count);
                    let mut sink = MsgPackStreamRowSink {
                        out: &mut self.buf,
                        keys: &self.keys,
                    };
                    let mut res = Ok(());
                    for (col_idx, col) in cols.iter().enumerate() {
                        if let Err(err) = write_wire_cell(col, row, col_idx, &mut sink) {
                            res = Err(err);
                            break;
                        }
                    }
                    res
                }
                ArrowWireFormat::ArrowIpcStream => unreachable!(),
            };
            if let Err(err) = row_res {
                self.buf.truncate(row_start);
                return Err(err);
            }
            self.rows_written += 1;
            if self.buf.len() >= self.chunk_limit {
                self.flush_buf(on_chunk)?;
            }
        }
        Ok(())
    }

    /// Emit the wire trailer (closing bracket, envelope suffix/count, or Arrow IPC EOS marker) and flush.
    pub fn write_tail<F>(&mut self, on_chunk: &mut F) -> Result<(), String>
    where
        F: FnMut(&[u8]) -> Result<(), String>,
    {
        match self.state {
            LifecycleState::Initial => {
                return Err("ArrowWireTranscoder::write_tail called before write_head".to_owned());
            }
            LifecycleState::Streaming => {}
            LifecycleState::Finished => {
                return Err("ArrowWireTranscoder::write_tail already called".to_owned());
            }
        }
        match &self.format {
            ArrowWireFormat::JsonArray => {
                self.buf.push(b']');
                self.flush_buf(on_chunk)?;
            }
            ArrowWireFormat::NdJson | ArrowWireFormat::MsgPackStream => {
                self.flush_buf(on_chunk)?;
            }
            ArrowWireFormat::EnvelopedJson(env) => {
                self.buf.push(b']');
                if let Some(ref count_field) = env.count_field {
                    self.buf.push(b',');
                    write_json_cell(&mut self.buf, WireCell::Str(count_field))?;
                    self.buf.push(b':');
                    write_json_cell(&mut self.buf, WireCell::U64(self.rows_written))?;
                }
                self.buf.extend_from_slice(env.suffix.as_bytes());
                self.flush_buf(on_chunk)?;
            }
            ArrowWireFormat::MsgPackArray { expected_rows } => {
                if self.rows_written != u64::from(*expected_rows) {
                    self.state = LifecycleState::Finished;
                    return Err(format!(
                        "MsgPackArray row count mismatch: expected {expected_rows}, wrote {}",
                        self.rows_written
                    ));
                }
                self.flush_buf(on_chunk)?;
            }
            ArrowWireFormat::ArrowIpcStream => {
                let mut writer = self
                    .ipc_writer
                    .take()
                    .ok_or_else(|| "ArrowIpcStream writer is not initialized".to_owned())?;
                writer
                    .finish()
                    .map_err(|e| format!("failed to finish Arrow IPC stream: {e}"))?;
                let mut inner = writer
                    .into_inner()
                    .map_err(|e| format!("failed to unwrap Arrow IPC stream buffer: {e}"))?;
                drain_vec_chunks(&mut inner, self.chunk_limit, on_chunk)?;
            }
        }
        self.state = LifecycleState::Finished;
        Ok(())
    }

    /// Transcode all batches from a synchronous [`RecordBatchReader`], returning total rows written.
    pub fn transcode_reader<R, F>(&mut self, reader: R, on_chunk: &mut F) -> Result<u64, String>
    where
        R: RecordBatchReader,
        F: FnMut(&[u8]) -> Result<(), String>,
    {
        self.write_head(on_chunk)?;
        for batch_res in reader {
            let batch = batch_res.map_err(|err| err.to_string())?;
            self.write_batch(&batch, on_chunk)?;
        }
        self.write_tail(on_chunk)?;
        Ok(self.rows_written)
    }

    /// Transcode all batches from an async [`ArrowStreamSource`], returning total rows written.
    pub async fn transcode_stream<S, F>(
        &mut self,
        stream: &mut S,
        on_chunk: &mut F,
    ) -> Result<u64, String>
    where
        S: ArrowStreamSource + Unpin,
        F: FnMut(&[u8]) -> Result<(), String>,
    {
        self.write_head(on_chunk)?;
        while let Some(batch_res) = stream.next_batch().await {
            let batch = batch_res.map_err(|err| err.to_string())?;
            self.write_batch(&batch, on_chunk)?;
        }
        self.write_tail(on_chunk)?;
        Ok(self.rows_written)
    }

    fn validate_batch_schema(&self, batch: &RecordBatch) -> Result<(), String> {
        let expected_fields = self.schema.fields();
        if batch.num_columns() != expected_fields.len() {
            return Err(format!(
                "Arrow batch schema mismatch: expected {} columns, got {}",
                expected_fields.len(),
                batch.num_columns()
            ));
        }
        let batch_schema = batch.schema();
        for (idx, (expected, (actual_field, col))) in expected_fields
            .iter()
            .zip(batch_schema.fields().iter().zip(batch.columns().iter()))
            .enumerate()
        {
            if actual_field.data_type() != expected.data_type()
                || col.data_type() != expected.data_type()
            {
                return Err(format!(
                    "Arrow batch schema mismatch at column {idx} ({}): expected {}, got {}",
                    expected.name(),
                    expected.data_type(),
                    col.data_type()
                ));
            }
        }
        Ok(())
    }

    fn flush_buf<F>(&mut self, on_chunk: &mut F) -> Result<(), String>
    where
        F: FnMut(&[u8]) -> Result<(), String>,
    {
        drain_vec_chunks(&mut self.buf, self.chunk_limit, on_chunk)
    }
}

fn drain_vec_chunks<F>(
    buf: &mut Vec<u8>,
    chunk_limit: usize,
    on_chunk: &mut F,
) -> Result<(), String>
where
    F: FnMut(&[u8]) -> Result<(), String>,
{
    if buf.is_empty() {
        return Ok(());
    }
    let result = buf.chunks(chunk_limit).try_for_each(on_chunk);
    buf.clear();
    if buf.capacity() > chunk_limit.saturating_mul(4) {
        buf.shrink_to(chunk_limit);
    }
    result
}

/// Encode all batches from a [`RecordBatchReader`] into a contiguous JSON or MessagePack array buffer.
///
/// Preserves exact [`WireOutputFormat::JsonBytes`] and [`WireOutputFormat::MsgPackBytes`] array
/// semantics without buffering every decoded [`RecordBatch`] simultaneously.
pub fn encode_reader_to_wire<R: RecordBatchReader>(
    reader: R,
    format: WireOutputFormat,
) -> Result<Vec<u8>, String> {
    let schema = reader.schema();
    match format {
        WireOutputFormat::JsonBytes => {
            let mut out = Vec::new();
            let mut transcoder = ArrowWireTranscoder::new(
                schema,
                ArrowWireFormat::JsonArray,
                DEFAULT_WIRE_CHUNK_BYTES,
            )?;
            transcoder.transcode_reader(reader, &mut |chunk| {
                out.extend_from_slice(chunk);
                Ok(())
            })?;
            Ok(out)
        }
        WireOutputFormat::MsgPackBytes => {
            const MAX_MP_ARRAY_HDR_LEN: usize = 5;
            let mut out = vec![0u8; MAX_MP_ARRAY_HDR_LEN];
            let mut transcoder = ArrowWireTranscoder::new(
                schema,
                ArrowWireFormat::MsgPackStream,
                DEFAULT_WIRE_CHUNK_BYTES,
            )?;
            let rows_u64 = transcoder.transcode_reader(reader, &mut |chunk| {
                out.extend_from_slice(chunk);
                Ok(())
            })?;
            if rows_u64 == 0 {
                return Ok(vec![0x90]);
            }
            let rows = usize::try_from(rows_u64)
                .map_err(|_| "MessagePack length exceeds u32::MAX".to_owned())?;
            check_mp_len(rows)?;
            let mut hdr = Vec::with_capacity(MAX_MP_ARRAY_HDR_LEN);
            write_mp_array_hdr(&mut hdr, rows);
            let hdr_len = hdr.len();
            let body_len = out.len() - MAX_MP_ARRAY_HDR_LEN;
            if hdr_len < MAX_MP_ARRAY_HDR_LEN {
                out.copy_within(MAX_MP_ARRAY_HDR_LEN.., hdr_len);
                out.truncate(hdr_len + body_len);
            }
            out[..hdr_len].copy_from_slice(&hdr);
            Ok(out)
        }
    }
}

struct StackBuf {
    buf: [u8; 64],
    len: usize,
}

impl StackBuf {
    #[inline]
    const fn new() -> Self {
        Self {
            buf: [0u8; 64],
            len: 0,
        }
    }

    #[inline]
    fn as_str(&self) -> &str {
        // SAFETY: All writers into `StackBuf` write valid UTF-8 / ASCII bytes.
        unsafe { std::str::from_utf8_unchecked(&self.buf[..self.len]) }
    }
}

impl std::fmt::Write for StackBuf {
    #[inline]
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let bytes = s.as_bytes();
        let next = self.len + bytes.len();
        if next > self.buf.len() {
            return Err(std::fmt::Error);
        }
        self.buf[self.len..next].copy_from_slice(bytes);
        self.len = next;
        Ok(())
    }
}

#[inline]
fn push_2digits(buf: &mut [u8; 64], pos: usize, val: u32) -> usize {
    buf[pos] = b'0' + ((val / 10) % 10) as u8;
    buf[pos + 1] = b'0' + (val % 10) as u8;
    pos + 2
}

#[inline]
fn push_3digits(buf: &mut [u8; 64], pos: usize, val: u32) -> usize {
    buf[pos] = b'0' + ((val / 100) % 10) as u8;
    buf[pos + 1] = b'0' + ((val / 10) % 10) as u8;
    buf[pos + 2] = b'0' + (val % 10) as u8;
    pos + 3
}

fn format_ts_stack(
    buf: &mut [u8; 64],
    secs: i64,
    nanos: u32,
    offset_secs: Option<i32>,
) -> Result<&str, String> {
    let utc_days = secs.div_euclid(86_400);
    if !(MIN_CHRONO_DATE_DAYS..=MAX_CHRONO_DATE_DAYS).contains(&utc_days) {
        return Err("Invalid Arrow timestamp".into());
    }
    let local_secs = match offset_secs {
        Some(off) => secs
            .checked_add(i64::from(off))
            .ok_or("Invalid Arrow timestamp")?,
        None => secs,
    };
    let local_us = local_secs
        .checked_mul(1_000_000)
        .ok_or("Invalid Arrow timestamp")?;
    let base = format_iso_timestamp_us(local_us);
    let base_bytes = base.as_str().as_bytes();
    buf[..base_bytes.len()].copy_from_slice(base_bytes);
    let mut pos = base_bytes.len();
    if nanos != 0 {
        buf[pos] = b'.';
        pos += 1;
        if nanos.is_multiple_of(1_000_000) {
            pos = push_3digits(buf, pos, nanos / 1_000_000);
        } else if nanos.is_multiple_of(1_000) {
            let us = nanos / 1_000;
            pos = push_3digits(buf, pos, us / 1_000);
            pos = push_3digits(buf, pos, us % 1_000);
        } else {
            pos = push_3digits(buf, pos, nanos / 1_000_000);
            pos = push_3digits(buf, pos, (nanos / 1_000) % 1_000);
            pos = push_3digits(buf, pos, nanos % 1_000);
        }
    }
    if let Some(off) = offset_secs {
        let (sign, abs_off) = if off < 0 {
            (b'-', off.unsigned_abs())
        } else {
            (b'+', off as u32)
        };
        buf[pos] = sign;
        pos = push_2digits(buf, pos + 1, abs_off / 3_600);
        buf[pos] = b':';
        pos = push_2digits(buf, pos + 1, (abs_off % 3_600) / 60);
    }
    // SAFETY: Only ASCII digits, `-`, `+`, `T`, `:`, `.` were written into `buf[..pos]`.
    Ok(unsafe { std::str::from_utf8_unchecked(&buf[..pos]) })
}

#[inline]
fn write_timestamp_cell<S: WireCellSink>(
    secs: i64,
    nanos: u32,
    tz: &WireTz,
    iana_dt: impl FnOnce(Tz) -> Result<StackBuf, String>,
    col_idx: usize,
    sink: &mut S,
) -> Result<(), String> {
    match tz {
        WireTz::Naive => {
            let mut buf = [0u8; 64];
            sink.write_cell(
                col_idx,
                WireCell::DateIso(format_ts_stack(&mut buf, secs, nanos, None)?),
            )
        }
        WireTz::FixedOffset(off) => {
            let mut buf = [0u8; 64];
            sink.write_cell(
                col_idx,
                WireCell::DateIso(format_ts_stack(&mut buf, secs, nanos, Some(*off))?),
            )
        }
        WireTz::Iana(parsed_tz) => {
            let sb = iana_dt(*parsed_tz)?;
            sink.write_cell(col_idx, WireCell::DateIso(sb.as_str()))
        }
    }
}

fn format_iana_dt(dt: impl std::fmt::Display) -> Result<StackBuf, String> {
    let mut sb = StackBuf::new();
    write!(&mut sb, "{dt}").map_err(|_| "Invalid Arrow timestamp".to_owned())?;
    Ok(sb)
}

fn write_wire_cell<S: WireCellSink>(
    col: &WireColumn<'_>,
    row: usize,
    col_idx: usize,
    sink: &mut S,
) -> Result<(), String> {
    macro_rules! guard_null {
        ($a:expr) => {
            if $a.is_null(row) {
                return sink.write_cell(col_idx, WireCell::Null);
            }
        };
    }
    macro_rules! emit_ts {
        ($a:expr, $tz:expr, $secs:expr, $nanos:expr) => {{
            guard_null!($a);
            write_timestamp_cell(
                $secs,
                $nanos,
                $tz,
                |parsed| {
                    let dt = $a
                        .value_as_datetime_with_tz(row, parsed)
                        .ok_or("Invalid Arrow timestamp")?;
                    format_iana_dt(dt.format("%Y-%m-%dT%H:%M:%S%.f%:z"))
                },
                col_idx,
                sink,
            )
        }};
    }
    match col {
        WireColumn::Null => sink.write_cell(col_idx, WireCell::Null),
        WireColumn::Boolean(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::Bool(a.value(row)))
        }
        WireColumn::Int8(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::I64(a.value(row).into()))
        }
        WireColumn::Int16(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::I64(a.value(row).into()))
        }
        WireColumn::Int32(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::I64(a.value(row).into()))
        }
        WireColumn::Int64(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::I64(a.value(row)))
        }
        WireColumn::UInt8(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::U64(a.value(row).into()))
        }
        WireColumn::UInt16(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::U64(a.value(row).into()))
        }
        WireColumn::UInt32(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::U64(a.value(row).into()))
        }
        WireColumn::UInt64(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::U64(a.value(row)))
        }
        WireColumn::Float16(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::F64(a.value(row).to_f64()))
        }
        WireColumn::Float32(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::F64(a.value(row).into()))
        }
        WireColumn::Float64(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::F64(a.value(row)))
        }
        WireColumn::Utf8(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::Str(a.value(row)))
        }
        WireColumn::LargeUtf8(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::Str(a.value(row)))
        }
        WireColumn::Utf8View(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::Str(a.value(row)))
        }
        WireColumn::Binary(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::Bytes(a.value(row)))
        }
        WireColumn::LargeBinary(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::Bytes(a.value(row)))
        }
        WireColumn::BinaryView(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::Bytes(a.value(row)))
        }
        WireColumn::FixedSizeBinary(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::Bytes(a.value(row)))
        }
        WireColumn::Decimal128(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::DecimalStr(&a.value_as_string(row)))
        }
        WireColumn::Decimal256(a) => {
            guard_null!(a);
            sink.write_cell(col_idx, WireCell::DecimalStr(&a.value_as_string(row)))
        }
        WireColumn::Date32(a) => {
            guard_null!(a);
            let days = i64::from(a.value(row));
            if !(MIN_CHRONO_DATE_DAYS..=MAX_CHRONO_DATE_DAYS).contains(&days) {
                return Err("Invalid Date32".into());
            }
            sink.write_cell(col_idx, WireCell::DateIso(format_iso_date(days).as_str()))
        }
        WireColumn::Date64(a) => {
            guard_null!(a);
            let days = a.value(row).div_euclid(86_400_000);
            if !(MIN_CHRONO_DATE_DAYS..=MAX_CHRONO_DATE_DAYS).contains(&days) {
                return Err("Invalid Date64".into());
            }
            sink.write_cell(col_idx, WireCell::DateIso(format_iso_date(days).as_str()))
        }
        WireColumn::TimestampSecond(a, tz) => emit_ts!(a, tz, a.value(row), 0),
        WireColumn::TimestampMillisecond(a, tz) => {
            guard_null!(a);
            let v = a.value(row);
            emit_ts!(
                a,
                tz,
                v.div_euclid(1_000),
                (v.rem_euclid(1_000) as u32) * 1_000_000
            )
        }
        WireColumn::TimestampMicrosecond(a, tz) => {
            guard_null!(a);
            let v = a.value(row);
            emit_ts!(
                a,
                tz,
                v.div_euclid(1_000_000),
                (v.rem_euclid(1_000_000) as u32) * 1_000
            )
        }
        WireColumn::TimestampNanosecond(a, tz) => {
            guard_null!(a);
            let v = a.value(row);
            emit_ts!(
                a,
                tz,
                v.div_euclid(1_000_000_000),
                v.rem_euclid(1_000_000_000) as u32
            )
        }
        WireColumn::List(a, child) => {
            guard_null!(a);
            let offsets = a.offsets();
            let start = usize::try_from(offsets[row]).map_err(|_| "negative Arrow list offset")?;
            let end =
                usize::try_from(offsets[row + 1]).map_err(|_| "negative Arrow list offset")?;
            write_list_range(child, start, end, col_idx, sink)
        }
        WireColumn::LargeList(a, child) => {
            guard_null!(a);
            let offsets = a.offsets();
            let start =
                usize::try_from(offsets[row]).map_err(|_| "negative Arrow large list offset")?;
            let end = usize::try_from(offsets[row + 1])
                .map_err(|_| "negative Arrow large list offset")?;
            write_list_range(child, start, end, col_idx, sink)
        }
        WireColumn::FixedSizeList(a, child) => {
            guard_null!(a);
            let start = a.value_offset_at(row);
            let width = usize::try_from(a.value_length())
                .map_err(|_| "negative Arrow fixed-size list width")?;
            let end = start
                .checked_add(width)
                .ok_or("Arrow fixed-size list offset overflow")?;
            write_list_range(child, start, end, col_idx, sink)
        }
        WireColumn::Struct { array, fields } => {
            guard_null!(array);
            let mut json = vec![b'{'];
            for (i, (name, child)) in fields.iter().enumerate() {
                if i != 0 {
                    json.push(b',');
                }
                write_json_cell(&mut json, WireCell::Str(name))?;
                json.push(b':');
                write_wire_cell(child, row, 0, &mut NestedJsonSink(&mut json))?;
            }
            json.push(b'}');
            sink.write_cell(col_idx, WireCell::RawJson(&json))
        }
        WireColumn::Unsupported(array) => {
            guard_null!(array);
            Err(format!(
                "Unsupported Arrow result type {}",
                array.data_type()
            ))
        }
    }
}

fn write_list_range<S: WireCellSink>(
    child: &WireColumn<'_>,
    start: usize,
    end: usize,
    col_idx: usize,
    sink: &mut S,
) -> Result<(), String> {
    let mut json = vec![b'['];
    for idx in start..end {
        if idx != start {
            json.push(b',');
        }
        write_wire_cell(child, idx, 0, &mut NestedJsonSink(&mut json))?;
    }
    json.push(b']');
    sink.write_cell(col_idx, WireCell::RawJson(&json))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Date32Array, RecordBatch, RecordBatchIterator};

    use super::*;

    #[test]
    fn chrono_date_and_utc_timestamp_bounds_match() {
        assert_eq!(MIN_CHRONO_DATE_DAYS, -96_465_292);
        assert_eq!(MAX_CHRONO_DATE_DAYS, 95_026_236);

        let mut buf = [0u8; 64];
        let min_secs = MIN_CHRONO_DATE_DAYS * 86_400;
        let max_secs = MAX_CHRONO_DATE_DAYS * 86_400 + 86_399;
        assert_eq!(
            format_ts_stack(&mut buf, min_secs, 0, None).unwrap(),
            "-262143-01-01T00:00:00"
        );
        assert_eq!(
            format_ts_stack(&mut buf, max_secs, 0, Some(3_600)).unwrap(),
            "+262143-01-01T00:59:59+01:00"
        );
        assert!(format_ts_stack(&mut buf, min_secs - 1, 0, Some(3_600)).is_err());
        assert!(format_ts_stack(&mut buf, max_secs + 1, 0, Some(-3_600)).is_err());

        let valid_dates = RecordBatch::try_from_iter(vec![(
            "d",
            Arc::new(Date32Array::from(vec![
                Some(MIN_CHRONO_DATE_DAYS as i32),
                Some(MAX_CHRONO_DATE_DAYS as i32),
            ])) as ArrayRef,
        )])
        .unwrap();
        let schema = valid_dates.schema();
        let reader = RecordBatchIterator::new(vec![Ok(valid_dates)], schema);
        let encoded = encode_reader_to_wire(reader, WireOutputFormat::JsonBytes).unwrap();
        let val: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(
            val,
            serde_json::json!([{"d": "-262143-01-01"}, {"d": "+262142-12-31"}])
        );
    }

    #[test]
    fn parse_fixed_offset_secs_validates_strict_ascii_offsets() {
        assert_eq!(parse_fixed_offset_secs("+05:30"), Some(19_800));
        assert_eq!(parse_fixed_offset_secs("-0530"), Some(-19_800));
        assert_eq!(parse_fixed_offset_secs("+02"), Some(7_200));
        assert_eq!(parse_fixed_offset_secs("-23:59"), Some(-86_340));
        for bad in ["+24:00", "+05:60", "-24:00", "+5:00", "+", "UTC", "+-5:-5"] {
            assert_eq!(parse_fixed_offset_secs(bad), None, "bad={bad:?}");
        }
    }

    #[test]
    fn scratch_buffer_shrinks_after_oversized_row_and_truncates_on_row_error() {
        let chunk_limit = 128usize;
        let big_str = "z".repeat(chunk_limit * 8);
        let big_batch = RecordBatch::try_from_iter(vec![(
            "s",
            Arc::new(StringArray::from(vec![big_str.as_str()])) as ArrayRef,
        )])
        .unwrap();
        let mut tx =
            ArrowWireTranscoder::new(big_batch.schema(), ArrowWireFormat::NdJson, chunk_limit)
                .unwrap();
        tx.write_head(&mut |_| Ok(())).unwrap();
        let mut out = Vec::new();
        tx.write_batch(&big_batch, &mut |c| {
            assert!(c.len() <= chunk_limit);
            out.extend_from_slice(c);
            Ok(())
        })
        .unwrap();
        assert!(
            tx.buf.capacity() <= chunk_limit * 4,
            "scratch buffer capacity {} must shrink below 4 * chunk_limit ({})",
            tx.buf.capacity(),
            chunk_limit * 4
        );
        let parsed: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(parsed["s"], big_str);

        // Row encoding error rolls back partial bytes in `self.buf`
        let err_batch = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            (
                "f",
                Arc::new(Float64Array::from(vec![1.5, f64::NAN])) as ArrayRef,
            ),
        ])
        .unwrap();
        let mut err_tx =
            ArrowWireTranscoder::new(err_batch.schema(), ArrowWireFormat::JsonArray, 4096).unwrap();
        err_tx.write_head(&mut |_| Ok(())).unwrap();
        assert!(err_tx.write_batch(&err_batch, &mut |_| Ok(())).is_err());
        assert_eq!(err_tx.rows_written(), 1);
        assert_eq!(err_tx.buf, br#"[{"id":1,"f":1.5}"#);
    }
}
