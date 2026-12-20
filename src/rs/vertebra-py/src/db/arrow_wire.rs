//! Encode Arrow IPC batches without constructing Python rows.

use std::fmt::Write as _;

use arrow_array::timezone::Tz;
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, FixedSizeListArray, Float16Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, RecordBatchReader, StringArray, StringViewArray, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, TimeUnit};
use vertebra_db::civil::{days_from_civil, format_iso_date, format_iso_timestamp_us};
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireOutputFormat, encode_rows, write_json_cell,
};

use super::arrow_ipc::GuardedIpcReader;

const MIN_CHRONO_DATE_DAYS: i64 = days_from_civil(-262_143, 1, 1);
const MAX_CHRONO_DATE_DAYS: i64 = days_from_civil(262_142, 12, 31);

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
pub(super) fn parse_fixed_offset_secs(tz: &str) -> Option<i32> {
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

struct ArrowRows<'a> {
    names: Vec<String>,
    batches: Vec<(usize, Vec<WireColumn<'a>>)>,
    rows: usize,
}

pub(super) fn encode(
    reader: GuardedIpcReader,
    format: WireOutputFormat,
) -> Result<Vec<u8>, String> {
    let names = reader
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut raw_batches = Vec::new();
    let mut rows = 0usize;
    for batch in reader {
        let batch = batch.map_err(|err| err.to_string())?;
        if batch.num_rows() != 0 {
            let offset = rows;
            rows = rows
                .checked_add(batch.num_rows())
                .ok_or("Arrow row count overflow")?;
            raw_batches.push((offset, batch));
        }
    }
    let mut prepared = Vec::with_capacity(raw_batches.len());
    for (offset, batch) in &raw_batches {
        let mut cols = Vec::with_capacity(batch.num_columns());
        for array in batch.columns() {
            cols.push(WireColumn::try_new(array.as_ref())?);
        }
        prepared.push((*offset, cols));
    }
    encode_rows(
        &ArrowRows {
            names,
            batches: prepared,
            rows,
        },
        format,
    )
}

struct DynSinkAdapter<'a>(&'a mut dyn WireCellSink);

impl WireCellSink for DynSinkAdapter<'_> {
    #[inline]
    fn write_cell(&mut self, col_idx: usize, cell: WireCell<'_>) -> Result<(), String> {
        self.0.write_cell(col_idx, cell)
    }
}

struct NestedJsonSink<'a>(&'a mut Vec<u8>);

impl WireCellSink for NestedJsonSink<'_> {
    #[inline]
    fn write_cell(&mut self, _col_idx: usize, cell: WireCell<'_>) -> Result<(), String> {
        write_json_cell(self.0, cell)
    }
}

impl RowWireEncoder for ArrowRows<'_> {
    fn column_names(&self) -> &[String] {
        &self.names
    }

    fn row_count(&self) -> usize {
        self.rows
    }

    fn encode_row(&self, index: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        let mut adapter = DynSinkAdapter(sink);
        self.encode_row_into(index, &mut adapter)
    }

    fn encode_row_into<S: WireCellSink>(&self, index: usize, sink: &mut S) -> Result<(), String> {
        let end = self.batches.partition_point(|(start, _)| *start <= index);
        let (start, cols) = &self.batches[end - 1];
        let local_row = index - start;
        for (col_idx, col) in cols.iter().enumerate() {
            write_wire_cell(col, local_row, col_idx, sink)?;
        }
        Ok(())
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

    use arrow_array::builder::{Int32Builder, ListBuilder};
    use arrow_array::{
        ArrayRef, BooleanArray, Date32Array, Date64Array, Decimal128Array, Int64Array, RecordBatch,
        StringArray, StructArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
    };
    use arrow_ipc::writer::StreamWriter;
    use vertebra_db::wire_encode::WireOutputFormat;

    use super::encode;
    use crate::db::arrow_ipc::{OwnedArrowIpcSlice, open_lazy_arrow_ipc_stream};
    use crate::db::cursor::ArrowBacking;

    fn encode_batches(
        batches: &[RecordBatch],
        format: WireOutputFormat,
    ) -> Result<Vec<u8>, String> {
        let mut buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut buf, &batches[0].schema()).unwrap();
            for batch in batches {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
        }
        let slice = OwnedArrowIpcSlice::try_new(
            ArrowBacking::Bytes(Arc::<[u8]>::from(buf.as_slice())),
            buf.len(),
        )?;
        let reader = open_lazy_arrow_ipc_stream(slice, false, None)?;
        encode(reader, format)
    }

    #[test]
    fn arrow_wire_formats_dates_timestamps_and_nested_values_identically() {
        let mut tags = ListBuilder::new(Int32Builder::new());
        tags.append_value([Some(1), None, Some(3)]);
        tags.append_null();

        let nested = StructArray::from(
            RecordBatch::try_from_iter(vec![(
                "ok",
                Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef,
            )])
            .unwrap(),
        );

        let batch = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef,
            ),
            (
                "d32",
                Arc::new(Date32Array::from(vec![Some(-1), Some(19_782)])) as ArrayRef,
            ),
            (
                "d64",
                Arc::new(Date64Array::from(vec![Some(0), None])) as ArrayRef,
            ),
            (
                "ts_s",
                Arc::new(TimestampSecondArray::from(vec![Some(-1), None])) as ArrayRef,
            ),
            (
                "ts_ms",
                Arc::new(
                    TimestampMillisecondArray::from(vec![Some(1_500), None]).with_timezone("UTC"),
                ) as ArrayRef,
            ),
            (
                "ts_us",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(1_000_042), None])
                        .with_timezone("+05:30"),
                ) as ArrayRef,
            ),
            (
                "ts_ns",
                Arc::new(
                    TimestampNanosecondArray::from(vec![Some(1), None]).with_timezone("-05:00"),
                ) as ArrayRef,
            ),
            (
                "dec",
                Arc::new(
                    Decimal128Array::from(vec![Some(1203), None])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ) as ArrayRef,
            ),
            (
                "name",
                Arc::new(StringArray::from(vec![Some("café"), None])) as ArrayRef,
            ),
            ("tags", Arc::new(tags.finish()) as ArrayRef),
            ("nested", Arc::new(nested) as ArrayRef),
        ])
        .unwrap();

        let json_bytes =
            encode_batches(std::slice::from_ref(&batch), WireOutputFormat::JsonBytes).unwrap();
        let val: serde_json::Value = serde_json::from_slice(&json_bytes).unwrap();
        assert_eq!(
            val,
            serde_json::json!([
                {
                    "id": 1,
                    "d32": "1969-12-31",
                    "d64": "1970-01-01",
                    "ts_s": "1969-12-31T23:59:59",
                    "ts_ms": "1970-01-01T00:00:01.500+00:00",
                    "ts_us": "1970-01-01T05:30:01.000042+05:30",
                    "ts_ns": "1969-12-31T19:00:00.000000001-05:00",
                    "dec": "12.03",
                    "name": "café",
                    "tags": [1, null, 3],
                    "nested": {"ok": true}
                },
                {
                    "id": 2,
                    "d32": "2024-02-29",
                    "d64": null,
                    "ts_s": null,
                    "ts_ms": null,
                    "ts_us": null,
                    "ts_ns": null,
                    "dec": null,
                    "name": null,
                    "tags": null,
                    "nested": {"ok": null}
                }
            ])
        );

        let mp_bytes = encode_batches(&[batch], WireOutputFormat::MsgPackBytes).unwrap();
        assert!(!mp_bytes.is_empty());
    }

    #[test]
    fn arrow_wire_rejects_invalid_timezone() {
        for bad in [
            "Invalid/Zone_Name",
            "+-5:-5",
            "++5:+5",
            "+-5-5",
            "+aéa",
            "+😀",
            "+24:00",
            "+05:60",
            "-24:00",
            "+5:00",
            "+",
        ] {
            let batch = RecordBatch::try_from_iter(vec![(
                "ts",
                Arc::new(TimestampMicrosecondArray::from(vec![Some(0)]).with_timezone(bad))
                    as ArrayRef,
            )])
            .unwrap();
            let err = encode_batches(&[batch], WireOutputFormat::JsonBytes).unwrap_err();
            assert!(
                err.contains("Invalid Arrow timezone"),
                "unexpected error for {bad:?}: {err}"
            );
        }

        assert_eq!(super::parse_fixed_offset_secs("+05:30"), Some(19_800));
        assert_eq!(super::parse_fixed_offset_secs("-0530"), Some(-19_800));
        assert_eq!(super::parse_fixed_offset_secs("+02"), Some(7_200));
        assert_eq!(super::parse_fixed_offset_secs("-23:59"), Some(-86_340));
    }

    #[test]
    fn arrow_wire_matches_exact_chrono_date_and_utc_timestamp_bounds() {
        assert_eq!(super::MIN_CHRONO_DATE_DAYS, -96_465_292);
        assert_eq!(super::MAX_CHRONO_DATE_DAYS, 95_026_236);

        let mut buf = [0u8; 64];
        let min_secs = super::MIN_CHRONO_DATE_DAYS * 86_400;
        let max_secs = super::MAX_CHRONO_DATE_DAYS * 86_400 + 86_399;
        assert_eq!(
            super::format_ts_stack(&mut buf, min_secs, 0, None).unwrap(),
            "-262143-01-01T00:00:00"
        );
        assert_eq!(
            super::format_ts_stack(&mut buf, max_secs, 0, Some(3_600)).unwrap(),
            "+262143-01-01T00:59:59+01:00"
        );
        assert!(super::format_ts_stack(&mut buf, min_secs - 1, 0, Some(3_600)).is_err());
        assert!(super::format_ts_stack(&mut buf, max_secs + 1, 0, Some(-3_600)).is_err());

        let valid_dates = RecordBatch::try_from_iter(vec![(
            "d",
            Arc::new(Date32Array::from(vec![
                Some(super::MIN_CHRONO_DATE_DAYS as i32),
                Some(super::MAX_CHRONO_DATE_DAYS as i32),
            ])) as ArrayRef,
        )])
        .unwrap();
        let encoded = encode_batches(&[valid_dates], WireOutputFormat::JsonBytes).unwrap();
        let val: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(
            val,
            serde_json::json!([{"d": "-262143-01-01"}, {"d": "+262142-12-31"}])
        );
    }
}
