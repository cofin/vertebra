//! Shared-memory `VTBARROW` Arrow IPC segment naming, framing, and direct Arrow-to-Mutation
//! columnar encoders for `vertebra-spanner`.

use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeBinaryArray, LargeListArray, LargeStringArray, ListArray, RecordBatch,
    StringArray, StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, TimeUnit};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use google_cloud_spanner::mutation::Mutation as OfficialMutation;
use google_cloud_spanner::value::Value as OfficialValue;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::ArrowFfiInput;
use vertebra_db::arrow_shm::{ShmArrowStreamWriter, write_shm_arrow_region_unregistered};
use vertebra_db::civil::{civil_from_days, format_iso_date};
use vertebra_db::py_broker::next_shm_name;

use crate::client::SpannerError;

/// Default initial byte capacity (`64 KiB`) when opening a Spanner `VTBARROW` stream writer.
pub const DEFAULT_SPANNER_ARROW_SHM_CAPACITY: usize = 64 * 1024;

/// Conservative per-commit mutated cell cap (`20,000` cells) keeping commits safely within
/// Spanner's `80,000` mutation limit even when tables maintain multiple secondary indexes.
pub const DEFAULT_SPANNER_ARROW_MAX_CELLS_PER_COMMIT: usize = 20_000;

/// Mutation operation applied to rows streamed into [`SpannerClient::load_from_arrow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpannerMutationMode {
    Insert,
    Update,
    InsertOrUpdate,
    Replace,
}

impl SpannerMutationMode {
    /// Parse a case-insensitive mutation mode (`insert`, `update`, `insert_or_update`, `replace`).
    pub fn from_str_mode(raw: &str) -> Result<Self, SpannerError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "insert" => Ok(Self::Insert),
            "update" => Ok(Self::Update),
            "insert_or_update" | "upsert" => Ok(Self::InsertOrUpdate),
            "replace" => Ok(Self::Replace),
            other => Err(SpannerError::InvalidArgument(format!(
                "unsupported Spanner Arrow mutation_mode {other:?}; expected 'insert', 'update', 'insert_or_update', or 'replace'"
            ))),
        }
    }
}

const SPANNER_SHM_PREFIX: &str = "/vtb-sp";
const SPANNER_SHM_SEP: char = '-';

/// Open a [`ShmArrowStreamWriter`] backed by a fresh `/vtb-sp-*` POSIX shared-memory segment
/// initialized with `schema_ipc_frame`.
pub fn open_spanner_shm_writer(
    schema_ipc_frame: &[u8],
) -> Result<ShmArrowStreamWriter, SpannerError> {
    let shm_name = next_shm_name(SPANNER_SHM_PREFIX, SPANNER_SHM_SEP);
    ShmArrowStreamWriter::create(
        &shm_name,
        DEFAULT_SPANNER_ARROW_SHM_CAPACITY,
        schema_ipc_frame,
    )
    .map_err(SpannerError::Protocol)
}

/// Write a complete Arrow IPC byte stream into an unregistered `VTBARROW` shared-memory region,
/// returning `(shm_name, payload_len, Arc<ShmRegion>)`.
pub fn write_spanner_shm_frame(
    ipc_bytes: &[u8],
) -> Result<(String, usize, Arc<ShmRegion>), SpannerError> {
    let shm_name = next_shm_name(SPANNER_SHM_PREFIX, SPANNER_SHM_SEP);
    write_shm_arrow_region_unregistered(&shm_name, ipc_bytes).map_err(SpannerError::Protocol)
}

/// Decode raw Arrow IPC bytes (or a `VTBARROW`-framed slice) into an [`ArrowFfiInput`].
pub fn decode_arrow_ipc_to_ffi_input(
    ipc_or_vtbarrow: &[u8],
) -> Result<ArrowFfiInput, SpannerError> {
    vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow(ipc_or_vtbarrow)
        .map_err(SpannerError::InvalidArgument)
}

fn format_rfc3339_utc(secs: i64, nanos: u32) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400) as u32;
    let (year, month, day) = civil_from_days(days);
    let hh = rem / 3_600;
    let mm = (rem % 3_600) / 60;
    let ss = rem % 60;
    if nanos == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hh:02}:{mm:02}:{ss:02}Z")
    } else {
        let frac_full = format!("{nanos:09}");
        let frac = frac_full.trim_end_matches('0');
        format!("{year:04}-{month:02}-{day:02}T{hh:02}:{mm:02}:{ss:02}.{frac}Z")
    }
}

fn format_decimal128(val: i128, scale: i8) -> String {
    let neg = val < 0;
    let abs = val.unsigned_abs();
    let sign = if neg && abs != 0 { "-" } else { "" };
    if scale <= 0 {
        let mut s = format!("{sign}{abs}");
        if abs != 0 && scale < 0 {
            for _ in 0..(-i32::from(scale)) {
                s.push('0');
            }
        }
        return s;
    }
    let scale_u = scale as usize;
    let digits = abs.to_string();
    if digits.len() <= scale_u {
        let mut s = String::with_capacity(sign.len() + 2 + scale_u);
        s.push_str(sign);
        s.push_str("0.");
        for _ in 0..(scale_u - digits.len()) {
            s.push('0');
        }
        s.push_str(&digits);
        s
    } else {
        let split = digits.len() - scale_u;
        let mut s = String::with_capacity(sign.len() + digits.len() + 1);
        s.push_str(sign);
        s.push_str(&digits[..split]);
        s.push('.');
        s.push_str(&digits[split..]);
        s
    }
}

#[inline]
fn encode_float_value(f: f64) -> OfficialValue {
    if f.is_nan() {
        "NaN".to_string().into()
    } else if f.is_infinite() {
        if f.is_sign_positive() {
            "Infinity".to_string().into()
        } else {
            "-Infinity".to_string().into()
        }
    } else {
        f.into()
    }
}

/// Columnar encoder bound once per Arrow [`RecordBatch`] column to emit [`OfficialValue`] cells
/// without per-cell downcasting or intermediate JSON/dict allocations.
pub enum SpannerColumnEncoder<'a> {
    Null,
    Bool(&'a BooleanArray),
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    FixedSizeBinary(&'a FixedSizeBinaryArray),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    TimestampSecond(&'a TimestampSecondArray),
    TimestampMillisecond(&'a TimestampMillisecondArray),
    TimestampMicrosecond(&'a TimestampMicrosecondArray),
    TimestampNanosecond(&'a TimestampNanosecondArray),
    Decimal128(&'a Decimal128Array, i8),
    List {
        array: &'a ListArray,
        values: Box<SpannerColumnEncoder<'a>>,
    },
    LargeList {
        array: &'a LargeListArray,
        values: Box<SpannerColumnEncoder<'a>>,
    },
}

impl<'a> SpannerColumnEncoder<'a> {
    /// Bind a columnar encoder for `array`.
    pub fn bind(array: &'a dyn Array, col_name: &str) -> Result<Self, SpannerError> {
        let mismatch = || {
            SpannerError::InvalidArgument(format!(
                "unsupported Arrow column type {:?} for Spanner column `{col_name}`",
                array.data_type()
            ))
        };
        macro_rules! bind_downcast {
            ($arr_ty:ty, $variant:path) => {
                array
                    .as_any()
                    .downcast_ref::<$arr_ty>()
                    .map($variant)
                    .ok_or_else(mismatch)
            };
        }
        match array.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Boolean => bind_downcast!(BooleanArray, Self::Bool),
            DataType::Int8 => bind_downcast!(Int8Array, Self::Int8),
            DataType::Int16 => bind_downcast!(Int16Array, Self::Int16),
            DataType::Int32 => bind_downcast!(Int32Array, Self::Int32),
            DataType::Int64 => bind_downcast!(Int64Array, Self::Int64),
            DataType::UInt8 => bind_downcast!(UInt8Array, Self::UInt8),
            DataType::UInt16 => bind_downcast!(UInt16Array, Self::UInt16),
            DataType::UInt32 => bind_downcast!(UInt32Array, Self::UInt32),
            DataType::UInt64 => bind_downcast!(UInt64Array, Self::UInt64),
            DataType::Float32 => bind_downcast!(Float32Array, Self::Float32),
            DataType::Float64 => bind_downcast!(Float64Array, Self::Float64),
            DataType::Utf8 => bind_downcast!(StringArray, Self::Utf8),
            DataType::LargeUtf8 => bind_downcast!(LargeStringArray, Self::LargeUtf8),
            DataType::Utf8View => bind_downcast!(StringViewArray, Self::Utf8View),
            DataType::Binary => bind_downcast!(BinaryArray, Self::Binary),
            DataType::LargeBinary => bind_downcast!(LargeBinaryArray, Self::LargeBinary),
            DataType::BinaryView => bind_downcast!(BinaryViewArray, Self::BinaryView),
            DataType::FixedSizeBinary(_) => {
                bind_downcast!(FixedSizeBinaryArray, Self::FixedSizeBinary)
            }
            DataType::Date32 => bind_downcast!(Date32Array, Self::Date32),
            DataType::Date64 => bind_downcast!(Date64Array, Self::Date64),
            DataType::Timestamp(TimeUnit::Second, _) => {
                bind_downcast!(TimestampSecondArray, Self::TimestampSecond)
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                bind_downcast!(TimestampMillisecondArray, Self::TimestampMillisecond)
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                bind_downcast!(TimestampMicrosecondArray, Self::TimestampMicrosecond)
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                bind_downcast!(TimestampNanosecondArray, Self::TimestampNanosecond)
            }
            DataType::Decimal128(_, scale) => array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .map(|arr| Self::Decimal128(arr, *scale))
                .ok_or_else(mismatch),
            DataType::List(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(mismatch)?;
                let values = Box::new(Self::bind(list.values().as_ref(), col_name)?);
                Ok(Self::List {
                    array: list,
                    values,
                })
            }
            DataType::LargeList(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(mismatch)?;
                let values = Box::new(Self::bind(list.values().as_ref(), col_name)?);
                Ok(Self::LargeList {
                    array: list,
                    values,
                })
            }
            _ => Err(mismatch()),
        }
    }

    /// Encode row `row_idx` into a Spanner [`OfficialValue`].
    #[inline]
    pub fn encode_row(&self, row_idx: usize) -> Result<OfficialValue, SpannerError> {
        match self {
            Self::Null => Ok(OfficialValue::null()),
            Self::Bool(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).into())
                }
            }
            Self::Int8(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::Int16(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::Int32(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::Int64(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::UInt8(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::UInt16(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::UInt32(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_string().into())
                }
            }
            Self::UInt64(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let v = i64::try_from(arr.value(row_idx)).map_err(|_| {
                        SpannerError::InvalidArgument(format!(
                            "UInt64 value {} overflows Spanner INT64",
                            arr.value(row_idx)
                        ))
                    })?;
                    Ok(v.to_string().into())
                }
            }
            Self::Float32(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(encode_float_value(f64::from(arr.value(row_idx))))
                }
            }
            Self::Float64(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(encode_float_value(arr.value(row_idx)))
                }
            }
            Self::Utf8(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_owned().into())
                }
            }
            Self::LargeUtf8(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_owned().into())
                }
            }
            Self::Utf8View(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(arr.value(row_idx).to_owned().into())
                }
            }
            Self::Binary(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(BASE64_STANDARD.encode(arr.value(row_idx)).into())
                }
            }
            Self::LargeBinary(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(BASE64_STANDARD.encode(arr.value(row_idx)).into())
                }
            }
            Self::BinaryView(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(BASE64_STANDARD.encode(arr.value(row_idx)).into())
                }
            }
            Self::FixedSizeBinary(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(BASE64_STANDARD.encode(arr.value(row_idx)).into())
                }
            }
            Self::Date32(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(format_iso_date(i64::from(arr.value(row_idx)))
                        .as_str()
                        .to_owned()
                        .into())
                }
            }
            Self::Date64(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let days = arr.value(row_idx).div_euclid(86_400_000);
                    Ok(format_iso_date(days).as_str().to_owned().into())
                }
            }
            Self::TimestampSecond(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(format_rfc3339_utc(arr.value(row_idx), 0).into())
                }
            }
            Self::TimestampMillisecond(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let ms = arr.value(row_idx);
                    let secs = ms.div_euclid(1_000);
                    let nanos = (ms.rem_euclid(1_000) * 1_000_000) as u32;
                    Ok(format_rfc3339_utc(secs, nanos).into())
                }
            }
            Self::TimestampMicrosecond(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let us = arr.value(row_idx);
                    let secs = us.div_euclid(1_000_000);
                    let nanos = (us.rem_euclid(1_000_000) * 1_000) as u32;
                    Ok(format_rfc3339_utc(secs, nanos).into())
                }
            }
            Self::TimestampNanosecond(arr) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    let ns = arr.value(row_idx);
                    let secs = ns.div_euclid(1_000_000_000);
                    let nanos = ns.rem_euclid(1_000_000_000) as u32;
                    Ok(format_rfc3339_utc(secs, nanos).into())
                }
            }
            Self::Decimal128(arr, scale) => {
                if arr.is_null(row_idx) {
                    Ok(OfficialValue::null())
                } else {
                    Ok(format_decimal128(arr.value(row_idx), *scale).into())
                }
            }
            Self::List { array, values } => {
                if array.is_null(row_idx) {
                    return Ok(OfficialValue::null());
                }
                let offsets = array.value_offsets();
                let start = offsets[row_idx] as usize;
                let end = offsets[row_idx + 1] as usize;
                let mut out = Vec::with_capacity(end.saturating_sub(start));
                for idx in start..end {
                    out.push(values.encode_row(idx)?);
                }
                Ok(out.into())
            }
            Self::LargeList { array, values } => {
                if array.is_null(row_idx) {
                    return Ok(OfficialValue::null());
                }
                let offsets = array.value_offsets();
                let start = offsets[row_idx] as usize;
                let end = offsets[row_idx + 1] as usize;
                let mut out = Vec::with_capacity(end.saturating_sub(start));
                for idx in start..end {
                    out.push(values.encode_row(idx)?);
                }
                Ok(out.into())
            }
        }
    }
}

/// Bind encoders once for all columns in `batch`.
pub fn bind_spanner_batch_encoders<'a>(
    batch: &'a RecordBatch,
    col_names: &[String],
) -> Result<Vec<SpannerColumnEncoder<'a>>, SpannerError> {
    let mut encoders = Vec::with_capacity(batch.num_columns());
    for (idx, col) in batch.columns().iter().enumerate() {
        let name = col_names
            .get(idx)
            .map(String::as_str)
            .unwrap_or_else(|| batch.schema_ref().field(idx).name().as_str());
        encoders.push(SpannerColumnEncoder::bind(col.as_ref(), name)?);
    }
    Ok(encoders)
}

/// Build one official Cloud Spanner [`OfficialMutation`] for row `row_idx` from pre-bound encoders.
pub fn build_spanner_mutation_row(
    mode: SpannerMutationMode,
    table: &str,
    col_names: &[String],
    encoders: &[SpannerColumnEncoder<'_>],
    row_idx: usize,
) -> Result<OfficialMutation, SpannerError> {
    match mode {
        SpannerMutationMode::Insert => {
            let mut builder = OfficialMutation::new_insert_builder(table);
            for (col, enc) in col_names.iter().zip(encoders.iter()) {
                builder = builder.set(col).to(enc.encode_row(row_idx)?);
            }
            Ok(builder.build())
        }
        SpannerMutationMode::Update => {
            let mut builder = OfficialMutation::new_update_builder(table);
            for (col, enc) in col_names.iter().zip(encoders.iter()) {
                builder = builder.set(col).to(enc.encode_row(row_idx)?);
            }
            Ok(builder.build())
        }
        SpannerMutationMode::InsertOrUpdate => {
            let mut builder = OfficialMutation::new_insert_or_update_builder(table);
            for (col, enc) in col_names.iter().zip(encoders.iter()) {
                builder = builder.set(col).to(enc.encode_row(row_idx)?);
            }
            Ok(builder.build())
        }
        SpannerMutationMode::Replace => {
            let mut builder = OfficialMutation::new_replace_builder(table);
            for (col, enc) in col_names.iter().zip(encoders.iter()) {
                builder = builder.set(col).to(enc.encode_row(row_idx)?);
            }
            Ok(builder.build())
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
        StringViewArray, TimestampMicrosecondArray,
    };
    use arrow_schema::{Field, Schema};
    use vertebra_db::arrow_shm::{
        ARROW_IPC_EOS_MARKER, SHM_ARROW_MAGIC, ShmArrowFrameHeader, read_shm_arrow_frame_with,
        release_shm_arrow_frame,
    };

    use super::*;

    #[test]
    fn spanner_shm_frame_and_stream_writer_roundtrip() {
        let payload = [0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00];
        let (shm_name, byte_len, region) =
            write_spanner_shm_frame(&payload).expect("write spanner shm frame");
        assert!(shm_name.starts_with("/vtb-sp-"));
        assert_eq!(byte_len, payload.len());

        // SAFETY: `region` was initialized by `write_spanner_shm_frame` and is immutable.
        let raw = unsafe { region.as_slice() };
        let header = ShmArrowFrameHeader::from_slice(raw).expect("valid VTBARROW header");
        assert_eq!(&header.magic, SHM_ARROW_MAGIC);
        assert_eq!(header.byte_len as usize, payload.len());
        assert_eq!(
            &raw[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + byte_len],
            &payload
        );

        let schema_prefix = [1u8, 2, 3, 4, 5, 6, 7, 8];
        let writer = open_spanner_shm_writer(&schema_prefix).expect("open spanner shm writer");
        let (registered_name, stream_len, _stream_region) =
            writer.finish().expect("finish spanner shm writer");
        assert_eq!(stream_len, schema_prefix.len() + ARROW_IPC_EOS_MARKER.len());
        let read_back = read_shm_arrow_frame_with(&registered_name, |bytes| bytes.to_vec())
            .expect("read back spanner shm stream");
        assert_eq!(&read_back[..8], &schema_prefix);
        assert_eq!(&read_back[8..], &ARROW_IPC_EOS_MARKER);
        assert!(release_shm_arrow_frame(&registered_name));
    }

    #[test]
    fn spanner_column_encoders_cover_scalar_and_temporal_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("active", DataType::Boolean, true),
            Field::new("score", DataType::Float64, true),
            Field::new("label", DataType::Utf8View, true),
            Field::new("raw", DataType::Binary, true),
            Field::new("day", DataType::Date32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("amt", DataType::Decimal128(10, 2), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![42, 99])),
                Arc::new(BooleanArray::from(vec![Some(true), None])),
                Arc::new(Float64Array::from(vec![Some(3.5), Some(f64::INFINITY)])),
                Arc::new(StringViewArray::from(vec![Some("alpha"), Some("beta")])),
                Arc::new(BinaryArray::from_opt_vec(vec![Some(b"hi"), None])),
                Arc::new(Date32Array::from(vec![Some(0), Some(20_000)])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(0),
                    Some(1_000_500),
                ])),
                Arc::new(
                    Decimal128Array::from(vec![Some(-12345), Some(5)])
                        .with_precision_and_scale(10, 2)
                        .expect("dec"),
                ),
            ],
        )
        .expect("batch");
        let cols: Vec<String> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let encoders = bind_spanner_batch_encoders(&batch, &cols).expect("bind");
        assert_eq!(encoders[0].encode_row(0).unwrap().as_str(), Some("42"));
        assert_eq!(encoders[1].encode_row(0).unwrap().as_bool(), Some(true));
        assert!(encoders[1].encode_row(1).unwrap().is_null());
        assert_eq!(encoders[2].encode_row(0).unwrap().as_f64(), Some(3.5));
        assert_eq!(
            encoders[2].encode_row(1).unwrap().as_str(),
            Some("Infinity")
        );
        assert_eq!(encoders[3].encode_row(0).unwrap().as_str(), Some("alpha"));
        assert_eq!(encoders[4].encode_row(0).unwrap().as_str(), Some("aGk="));
        assert_eq!(
            encoders[5].encode_row(0).unwrap().as_str(),
            Some("1970-01-01")
        );
        assert_eq!(
            encoders[6].encode_row(0).unwrap().as_str(),
            Some("1970-01-01T00:00:00Z")
        );
        assert_eq!(
            encoders[6].encode_row(1).unwrap().as_str(),
            Some("1970-01-01T00:00:01.0005Z")
        );
        assert_eq!(encoders[7].encode_row(0).unwrap().as_str(), Some("-123.45"));
        assert_eq!(encoders[7].encode_row(1).unwrap().as_str(), Some("0.05"));

        let _mut0 = build_spanner_mutation_row(
            SpannerMutationMode::InsertOrUpdate,
            "items",
            &cols,
            &encoders,
            0,
        )
        .expect("mutation");
    }
}
