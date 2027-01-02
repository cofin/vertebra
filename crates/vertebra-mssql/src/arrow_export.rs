//! Zero-copy `VTBARROW` POSIX shared-memory Arrow IPC materialization and `ShmCapsule` handoff
//! for `vertebra-mssql`.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, Time64NanosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{Datelike, NaiveTime, Timelike};
use tiberius::ColumnType;
use tiberius::numeric::Numeric;
use tokio::sync::mpsc;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::arrow_shm::{
    ArrowIpcDelivery, ThresholdArrowBatchWriter, write_batches_to_shm_unregistered,
};
use vertebra_db::{
    ArrowStreamSource, CancelHandle, ChannelArrowStreamSource, TransportError, VecArrowStreamSource,
};

use crate::codecs::{MssqlCellValue, MssqlColumnMeta, MssqlQueryResult, format_numeric};
use crate::errors::{MssqlError, MssqlErrorKind};
use crate::transport::{MssqlCancelHandle, MssqlCancelState};

/// Tuple `(shm_name, payload_len, row_count, Arc<ShmRegion>)` returned by `VTBARROW` materializers.
pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>);

const UNIX_EPOCH_CE_DAYS: i32 = 719_163;
const MSSQL_SHM_PREFIX: &str = "/vtb-ms";
const MSSQL_SHM_SEP: char = '-';
const MSSQL_ARROW_SHM_CAPACITY: usize = 64 * 1024;
const MAX_DECIMAL_PRECISION: u8 = 38;
const MAX_DECIMAL_MAGNITUDE_EXCLUSIVE: u128 = 100_000_000_000_000_000_000_000_000_000_000_000_000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
const MAX_SUBSECOND_NANOS: u32 = 999_999_999;
pub(crate) const ARROW_EXTENSION_NAME_KEY: &str = "ARROW:extension:name";
pub(crate) const ARROW_UUID_EXTENSION_NAME: &str = "arrow.uuid";

#[inline]
fn digit_count_u128(mut value: u128) -> u8 {
    if value == 0 {
        return 1;
    }
    let mut digits = 0u8;
    while value > 0 {
        value /= 10;
        digits = digits.saturating_add(1);
    }
    digits
}

#[inline]
fn decimal_magnitude_fits_precision(magnitude: u128, precision: u8) -> bool {
    if precision == 0 || precision > MAX_DECIMAL_PRECISION {
        return false;
    }
    if precision == MAX_DECIMAL_PRECISION {
        magnitude < MAX_DECIMAL_MAGNITUDE_EXCLUSIVE
    } else {
        magnitude < 10_u128.pow(u32::from(precision))
    }
}

fn infer_decimal_precision_scale(rows: &[Vec<MssqlCellValue>], col_idx: usize) -> (u8, i8) {
    let mut found_any = false;
    let mut max_scale = 0u8;
    for row in rows {
        if let Some(MssqlCellValue::Decimal(num)) = row.get(col_idx) {
            found_any = true;
            max_scale = max_scale.max(num.scale());
        }
    }
    if !found_any {
        return (MAX_DECIMAL_PRECISION, 0);
    }

    let target_scale = max_scale.min(MAX_DECIMAL_PRECISION);
    let mut max_digits = 1u8;
    for row in rows {
        if let Some(MssqlCellValue::Decimal(num)) = row.get(col_idx) {
            let mag = num.value().unsigned_abs();
            let digits = if mag == 0 {
                1
            } else {
                let delta = target_scale.saturating_sub(num.scale());
                digit_count_u128(mag).saturating_add(delta)
            };
            max_digits = max_digits.max(digits);
        }
    }

    let precision = max_digits.max(target_scale).clamp(1, MAX_DECIMAL_PRECISION);
    (precision, target_scale as i8)
}

fn resolve_decimal_precision_scale(
    col: &MssqlColumnMeta,
    rows: &[Vec<MssqlCellValue>],
    col_idx: usize,
) -> (u8, i8) {
    if let (Some(p), Some(s)) = (col.precision, col.scale)
        && (1..=MAX_DECIMAL_PRECISION).contains(&p)
        && s <= p
    {
        return (p, s as i8);
    }
    infer_decimal_precision_scale(rows, col_idx)
}

fn rescale_numeric_to_i128(
    num: Numeric,
    target_precision: u8,
    target_scale: i8,
) -> Result<i128, MssqlError> {
    if !(1..=MAX_DECIMAL_PRECISION).contains(&target_precision)
        || target_scale < 0
        || (target_scale as u8) > target_precision
    {
        return Err(MssqlError::data(format!(
            "invalid Arrow Decimal128({target_precision}, {target_scale}) target specification"
        )));
    }

    let target_s = target_scale as u8;
    let row_scale = num.scale();
    let raw_val = num.value();
    let negative = raw_val < 0;
    let mag = raw_val.unsigned_abs();

    let scaled_mag = if target_s > row_scale {
        let delta = u32::from(target_s - row_scale);
        let factor = if delta == u32::from(MAX_DECIMAL_PRECISION) {
            MAX_DECIMAL_MAGNITUDE_EXCLUSIVE
        } else {
            10_u128.pow(delta)
        };
        mag.checked_mul(factor).ok_or_else(|| {
            MssqlError::data(format!(
                "TDS decimal {} overflows Decimal128({target_precision}, {target_s})",
                format_numeric(num)
            ))
        })?
    } else if target_s < row_scale {
        let delta = u32::from(row_scale - target_s);
        let factor = if delta == u32::from(MAX_DECIMAL_PRECISION) {
            MAX_DECIMAL_MAGNITUDE_EXCLUSIVE
        } else {
            10_u128.pow(delta)
        };
        if !mag.is_multiple_of(factor) {
            return Err(MssqlError::data(format!(
                "TDS decimal {} cannot be rescaled from scale {row_scale} to {target_s} without precision loss",
                format_numeric(num)
            )));
        }
        mag / factor
    } else {
        mag
    };

    if !decimal_magnitude_fits_precision(scaled_mag, target_precision) {
        return Err(MssqlError::data(format!(
            "TDS decimal {} exceeds Decimal128({target_precision}, {target_s}) precision",
            format_numeric(num)
        )));
    }

    if scaled_mag == 0 {
        return Ok(0);
    }
    let signed = scaled_mag as i128;
    Ok(if negative { -signed } else { signed })
}

#[inline]
fn naive_time_to_nanos(t: NaiveTime) -> i64 {
    let subsec = t.nanosecond().min(MAX_SUBSECOND_NANOS);
    i64::from(t.num_seconds_from_midnight()) * NANOS_PER_SECOND + i64::from(subsec)
}

fn first_non_null_is_uuid(rows: &[Vec<MssqlCellValue>], col_idx: usize) -> bool {
    for row in rows {
        if let Some(cell) = row.get(col_idx) {
            match cell {
                MssqlCellValue::Null => continue,
                MssqlCellValue::Uuid(_) => return true,
                _ => return false,
            }
        }
    }
    false
}

/// Map a [`ColumnType`] and sample column values onto an Arrow [`DataType`].
pub fn column_to_arrow_data_type(
    col_type: ColumnType,
    rows: &[Vec<MssqlCellValue>],
    col_idx: usize,
) -> DataType {
    match col_type {
        ColumnType::Bit | ColumnType::Bitn => DataType::Boolean,
        ColumnType::Int1
        | ColumnType::Int2
        | ColumnType::Int4
        | ColumnType::Int8
        | ColumnType::Intn => DataType::Int64,
        ColumnType::Float4
        | ColumnType::Float8
        | ColumnType::Floatn
        | ColumnType::Money
        | ColumnType::Money4 => DataType::Float64,
        ColumnType::Decimaln | ColumnType::Numericn => {
            let (p, s) = infer_decimal_precision_scale(rows, col_idx);
            DataType::Decimal128(p, s)
        }
        ColumnType::Daten => DataType::Date32,
        ColumnType::Timen => DataType::Time64(TimeUnit::Nanosecond),
        ColumnType::Datetime
        | ColumnType::Datetime4
        | ColumnType::Datetimen
        | ColumnType::Datetime2 => DataType::Timestamp(TimeUnit::Microsecond, None),
        ColumnType::DatetimeOffsetn => {
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        }
        ColumnType::Guid => DataType::FixedSizeBinary(16),
        ColumnType::BigVarBin | ColumnType::BigBinary | ColumnType::Image => DataType::Binary,
        ColumnType::Xml
        | ColumnType::BigVarChar
        | ColumnType::BigChar
        | ColumnType::NVarchar
        | ColumnType::NChar
        | ColumnType::Text
        | ColumnType::NText => DataType::Utf8,
        ColumnType::Null | ColumnType::Udt | ColumnType::SSVariant => {
            for row in rows {
                if let Some(cell) = row.get(col_idx) {
                    match cell {
                        MssqlCellValue::Null => continue,
                        MssqlCellValue::Bool(_) => return DataType::Boolean,
                        MssqlCellValue::Int64(_) => return DataType::Int64,
                        MssqlCellValue::Float64(_) => return DataType::Float64,
                        MssqlCellValue::Decimal(_) => {
                            let (p, s) = infer_decimal_precision_scale(rows, col_idx);
                            return DataType::Decimal128(p, s);
                        }
                        MssqlCellValue::Uuid(_) => return DataType::FixedSizeBinary(16),
                        MssqlCellValue::Time(_) => return DataType::Time64(TimeUnit::Nanosecond),
                        MssqlCellValue::Bytes(_) => return DataType::Binary,
                        MssqlCellValue::Date(_) => return DataType::Date32,
                        MssqlCellValue::DateTime(_) => {
                            return DataType::Timestamp(TimeUnit::Microsecond, None);
                        }
                        MssqlCellValue::DateTimeOffset(_) => {
                            return DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
                        }
                        MssqlCellValue::String(_) | MssqlCellValue::Xml(_) => {
                            return DataType::Utf8;
                        }
                    }
                }
            }
            DataType::Utf8
        }
    }
}

/// Build an Arrow [`Field`] for a single [`MssqlColumnMeta`], attaching canonical extension
/// metadata (such as `arrow.uuid` on `Guid` columns) and declared decimal precision/scale.
pub fn column_to_arrow_field(
    col: &MssqlColumnMeta,
    rows: &[Vec<MssqlCellValue>],
    col_idx: usize,
) -> Field {
    let dt = match col.column_type {
        ColumnType::Decimaln | ColumnType::Numericn => {
            let (p, s) = resolve_decimal_precision_scale(col, rows, col_idx);
            DataType::Decimal128(p, s)
        }
        other => column_to_arrow_data_type(other, rows, col_idx),
    };
    let is_uuid = col.column_type == ColumnType::Guid
        || (matches!(
            col.column_type,
            ColumnType::Null | ColumnType::Udt | ColumnType::SSVariant
        ) && first_non_null_is_uuid(rows, col_idx));
    if is_uuid {
        let mut metadata = HashMap::with_capacity(1);
        metadata.insert(
            ARROW_EXTENSION_NAME_KEY.to_string(),
            ARROW_UUID_EXTENSION_NAME.to_string(),
        );
        Field::new(&col.name, dt, true).with_metadata(metadata)
    } else {
        Field::new(&col.name, dt, true)
    }
}

/// Build an Arrow [`Schema`] for the given [`MssqlColumnMeta`] slice and sample rows.
pub fn build_arrow_schema(
    columns: &[MssqlColumnMeta],
    rows: &[Vec<MssqlCellValue>],
) -> Arc<Schema> {
    let fields: Vec<Field> = columns
        .iter()
        .enumerate()
        .map(|(idx, col)| column_to_arrow_field(col, rows, idx))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Convert a slice of decoded rows into an Arrow [`RecordBatch`].
pub fn rows_to_record_batch(
    schema: Arc<Schema>,
    rows: &[Vec<MssqlCellValue>],
) -> Result<RecordBatch, MssqlError> {
    if schema.fields().is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }

    let num_rows = rows.len();
    let mut columns_out: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let array: ArrayRef = match field.data_type() {
            DataType::Boolean => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(MssqlCellValue::Bool(b)) => vals.push(Some(*b)),
                        Some(MssqlCellValue::Int64(n)) => vals.push(Some(*n != 0)),
                        _ => vals.push(None),
                    }
                }
                Arc::new(BooleanArray::from(vals))
            }
            DataType::Int64 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(MssqlCellValue::Int64(n)) => vals.push(Some(*n)),
                        Some(MssqlCellValue::Bool(b)) => vals.push(Some(i64::from(*b))),
                        _ => vals.push(None),
                    }
                }
                Arc::new(Int64Array::from(vals))
            }
            DataType::Float64 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(MssqlCellValue::Float64(f)) => vals.push(Some(*f)),
                        Some(MssqlCellValue::Int64(n)) => vals.push(Some(*n as f64)),
                        _ => vals.push(None),
                    }
                }
                Arc::new(Float64Array::from(vals))
            }
            DataType::Decimal128(precision, scale) => {
                let mut vals = Vec::with_capacity(num_rows);
                for (row_idx, row) in rows.iter().enumerate() {
                    match row.get(col_idx) {
                        None | Some(MssqlCellValue::Null) => vals.push(None),
                        Some(MssqlCellValue::Decimal(num)) => {
                            vals.push(Some(rescale_numeric_to_i128(*num, *precision, *scale)?));
                        }
                        Some(other) => {
                            return Err(MssqlError::data(format!(
                                "column `{}` row {row_idx}: expected Decimal for Decimal128({precision}, {scale}), got {other:?}",
                                field.name()
                            )));
                        }
                    }
                }
                let arr = Decimal128Array::from(vals)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|e| {
                        MssqlError::data(format!(
                            "column `{}`: invalid Arrow Decimal128({precision}, {scale}): {e}",
                            field.name()
                        ))
                    })?;
                Arc::new(arr)
            }
            DataType::Date32 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(MssqlCellValue::Date(d)) => {
                            vals.push(Some(d.num_days_from_ce() - UNIX_EPOCH_CE_DAYS));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(Date32Array::from(vals))
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                let mut vals = Vec::with_capacity(num_rows);
                for (row_idx, row) in rows.iter().enumerate() {
                    match row.get(col_idx) {
                        None | Some(MssqlCellValue::Null) => vals.push(None),
                        Some(MssqlCellValue::Time(t)) => vals.push(Some(naive_time_to_nanos(*t))),
                        Some(other) => {
                            return Err(MssqlError::data(format!(
                                "column `{}` row {row_idx}: expected Time for Time64(Nanosecond), got {other:?}",
                                field.name()
                            )));
                        }
                    }
                }
                Arc::new(Time64NanosecondArray::from(vals))
            }
            DataType::Timestamp(TimeUnit::Microsecond, tz_opt) => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(MssqlCellValue::DateTime(dt)) => {
                            vals.push(Some(dt.and_utc().timestamp_micros()));
                        }
                        Some(MssqlCellValue::DateTimeOffset(dto)) => {
                            vals.push(Some(dto.timestamp_micros()));
                        }
                        _ => vals.push(None),
                    }
                }
                let arr = TimestampMicrosecondArray::from(vals).with_timezone_opt(tz_opt.clone());
                Arc::new(arr)
            }
            DataType::FixedSizeBinary(16) => {
                let mut builder = FixedSizeBinaryBuilder::with_capacity(num_rows, 16);
                for (row_idx, row) in rows.iter().enumerate() {
                    match row.get(col_idx) {
                        None | Some(MssqlCellValue::Null) => builder.append_null(),
                        Some(MssqlCellValue::Uuid(u)) => {
                            builder.append_value(u.as_bytes()).map_err(|e| {
                                MssqlError::data(format!(
                                    "column `{}` row {row_idx}: failed to append UUID bytes: {e}",
                                    field.name()
                                ))
                            })?;
                        }
                        Some(MssqlCellValue::Bytes(b)) if b.len() == 16 => {
                            builder.append_value(b.as_slice()).map_err(|e| {
                                MssqlError::data(format!(
                                    "column `{}` row {row_idx}: failed to append 16-byte binary value: {e}",
                                    field.name()
                                ))
                            })?;
                        }
                        Some(MssqlCellValue::Bytes(b)) => {
                            return Err(MssqlError::data(format!(
                                "column `{}` row {row_idx}: expected 16 bytes for FixedSizeBinary(16), got {} bytes",
                                field.name(),
                                b.len()
                            )));
                        }
                        Some(other) => {
                            return Err(MssqlError::data(format!(
                                "column `{}` row {row_idx}: expected Uuid or 16-byte Bytes for FixedSizeBinary(16), got {other:?}",
                                field.name()
                            )));
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Binary => {
                let mut vals: Vec<Option<&[u8]>> = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(MssqlCellValue::Bytes(b)) => vals.push(Some(b.as_slice())),
                        Some(MssqlCellValue::String(s)) => vals.push(Some(s.as_bytes())),
                        _ => vals.push(None),
                    }
                }
                Arc::new(BinaryArray::from_opt_vec(vals))
            }
            _ => {
                let mut vals: Vec<Option<String>> = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        None | Some(MssqlCellValue::Null) => vals.push(None),
                        Some(MssqlCellValue::String(s) | MssqlCellValue::Xml(s)) => {
                            vals.push(Some(s.clone()))
                        }
                        Some(MssqlCellValue::Decimal(d)) => vals.push(Some(format_numeric(*d))),
                        Some(MssqlCellValue::Uuid(u)) => vals.push(Some(u.to_string())),
                        Some(MssqlCellValue::Time(t)) => vals.push(Some(t.to_string())),
                        Some(MssqlCellValue::Date(d)) => vals.push(Some(d.to_string())),
                        Some(MssqlCellValue::DateTime(dt)) => {
                            vals.push(Some(dt.format("%Y-%m-%dT%H:%M:%S%.f").to_string()))
                        }
                        Some(MssqlCellValue::DateTimeOffset(dto)) => {
                            vals.push(Some(dto.to_rfc3339()))
                        }
                        Some(MssqlCellValue::Bool(b)) => vals.push(Some(b.to_string())),
                        Some(MssqlCellValue::Int64(n)) => vals.push(Some(n.to_string())),
                        Some(MssqlCellValue::Float64(f)) => vals.push(Some(f.to_string())),
                        Some(MssqlCellValue::Bytes(b)) => {
                            vals.push(Some(String::from_utf8_lossy(b).into_owned()))
                        }
                    }
                }
                Arc::new(StringArray::from(vals))
            }
        };
        columns_out.push(array);
    }

    RecordBatch::try_new(schema, columns_out)
        .map_err(|e| MssqlError::data(format!("failed to construct Arrow RecordBatch: {e}")))
}

fn write_batch_to_shm(batch: &RecordBatch) -> Result<ShmArrowBatchPart, MssqlError> {
    let shm_name = next_shm_name(MSSQL_SHM_PREFIX, MSSQL_SHM_SEP);
    write_batches_to_shm_unregistered(&shm_name, batch.schema_ref(), std::slice::from_ref(batch))
        .map_err(MssqlError::data)
}

/// Materialize an [`MssqlQueryResult`] into one Arrow IPC stream.
///
/// Results with fewer than `threshold_rows` rows are delivered inline while they stay below
/// [`MAX_INLINE_ARROW_IPC_BYTES`](vertebra_db::arrow_shm::MAX_INLINE_ARROW_IPC_BYTES).
/// Larger results use an unregistered `VTBARROW` shared-memory region.
pub fn query_result_to_arrow(
    res: &MssqlQueryResult,
    threshold_rows: usize,
) -> Result<ArrowIpcDelivery, MssqlError> {
    let schema = build_arrow_schema(&res.columns, &res.rows);
    let batch = rows_to_record_batch(schema, &res.rows)?;
    let mut writer = ThresholdArrowBatchWriter::create(
        &next_shm_name(MSSQL_SHM_PREFIX, MSSQL_SHM_SEP),
        MSSQL_ARROW_SHM_CAPACITY,
        batch.schema_ref(),
        threshold_rows,
    )
    .map_err(MssqlError::data)?;
    writer.write(&batch).map_err(MssqlError::data)?;
    writer.finish().map_err(MssqlError::data)
}

/// Materialize an [`MssqlQueryResult`] into chunked `VTBARROW` shared-memory [`ShmRegion`]s
/// of at most `batch_size` rows each.
pub fn query_result_to_shm_arrow_batches(
    res: &MssqlQueryResult,
    batch_size: usize,
) -> Result<Vec<ShmArrowBatchPart>, MssqlError> {
    let step = batch_size.max(1);
    let schema = build_arrow_schema(&res.columns, &res.rows);
    if res.rows.is_empty() {
        let empty_batch = rows_to_record_batch(schema, &[])?;
        return Ok(vec![write_batch_to_shm(&empty_batch)?]);
    }

    let mut out = Vec::new();
    for chunk in res.rows.chunks(step) {
        let batch = rows_to_record_batch(Arc::clone(&schema), chunk)?;
        out.push(write_batch_to_shm(&batch)?);
    }
    Ok(out)
}

/// Map an [`MssqlError`] onto a canonical [`TransportError`] without panicking.
#[must_use]
pub fn mssql_error_to_transport(err: MssqlError) -> TransportError {
    match err.kind {
        MssqlErrorKind::QueryCancelled => TransportError::Cancelled,
        MssqlErrorKind::Interface | MssqlErrorKind::Data | MssqlErrorKind::NotSupported => {
            TransportError::InvalidConfig(err.message)
        }
        MssqlErrorKind::ConnectionFailure => {
            let lower = err.message.to_ascii_lowercase();
            if lower.contains("closed") || lower.contains("eof") {
                TransportError::Closed
            } else {
                TransportError::Io(std::io::Error::other(err.message))
            }
        }
        _ => TransportError::Io(std::io::Error::other(err.message)),
    }
}

enum MssqlArrowStreamInner {
    Channel(ChannelArrowStreamSource),
    ChunkedRows {
        rows: Vec<Vec<MssqlCellValue>>,
        offset: usize,
        batch_size: usize,
        cancel_state: Option<Arc<MssqlCancelState>>,
        exhausted: bool,
    },
    Batches(VecArrowStreamSource),
}

/// Pure-Rust [`ArrowStreamSource`] streaming chunked Arrow [`RecordBatch`]es for SQL Server.
pub struct MssqlArrowStream {
    schema: SchemaRef,
    cancel: Option<Arc<dyn CancelHandle>>,
    inner: MssqlArrowStreamInner,
}

impl std::fmt::Debug for MssqlArrowStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match &self.inner {
            MssqlArrowStreamInner::Channel(_) => "channel",
            MssqlArrowStreamInner::ChunkedRows { .. } => "chunked_rows",
            MssqlArrowStreamInner::Batches(_) => "batches",
        };
        f.debug_struct("MssqlArrowStream")
            .field("kind", &kind)
            .field("columns", &self.schema.fields().len())
            .field("has_cancel", &self.cancel.is_some())
            .finish()
    }
}

impl MssqlArrowStream {
    /// Create a bounded-channel [`MssqlArrowStream`] paired with an optional [`CancelHandle`].
    #[must_use]
    pub fn from_channel(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let source = ChannelArrowStreamSource::new(Arc::clone(&schema), rx, None);
        Self {
            schema,
            cancel,
            inner: MssqlArrowStreamInner::Channel(source),
        }
    }

    /// Create an [`MssqlArrowStream`] over pre-built [`RecordBatch`]es, preserving `schema()` even
    /// when `batches` is empty.
    #[must_use]
    pub fn from_batches(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let source = VecArrowStreamSource::new(Arc::clone(&schema), batches);
        Self {
            schema,
            cancel,
            inner: MssqlArrowStreamInner::Batches(source),
        }
    }

    /// Create an incrementally chunked [`MssqlArrowStream`] from decoded TDS `columns` and `rows`
    /// encoded via [`rows_to_record_batch`], preserving `schema()` on zero rows.
    #[must_use]
    pub fn from_rows(
        columns: &[MssqlColumnMeta],
        rows: Vec<Vec<MssqlCellValue>>,
        batch_size: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let schema = build_arrow_schema(columns, &rows);
        Self {
            schema,
            cancel,
            inner: MssqlArrowStreamInner::ChunkedRows {
                rows,
                offset: 0,
                batch_size: batch_size.max(1),
                cancel_state: None,
                exhausted: false,
            },
        }
    }

    /// Create an incrementally chunked [`MssqlArrowStream`] from an [`MssqlQueryResult`].
    #[must_use]
    pub fn from_query_result(
        result: MssqlQueryResult,
        batch_size: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        Self::from_rows(&result.columns, result.rows, batch_size, cancel)
    }

    /// Pair this stream with a shared [`MssqlCancelState`] so out-of-band `cancel()` signals
    /// abort subsequent chunk pulls with [`TransportError::Cancelled`].
    #[must_use]
    pub fn with_cancel_state(mut self, state: Arc<MssqlCancelState>) -> Self {
        self.cancel = Some(Arc::new(MssqlCancelHandle::new(Arc::clone(&state))));
        if let MssqlArrowStreamInner::ChunkedRows { cancel_state, .. } = &mut self.inner {
            *cancel_state = Some(state);
        }
        self
    }

    /// Attach or replace the stream's out-of-band [`CancelHandle`].
    #[must_use]
    pub fn with_cancel(mut self, cancel: Arc<dyn CancelHandle>) -> Self {
        self.cancel = Some(cancel);
        self
    }
}

impl ArrowStreamSource for MssqlArrowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        let schema = Arc::clone(&self.schema);
        match &mut self.inner {
            MssqlArrowStreamInner::Channel(source) => Pin::new(source).poll_next_batch(cx),
            MssqlArrowStreamInner::Batches(source) => Pin::new(source).poll_next_batch(cx),
            MssqlArrowStreamInner::ChunkedRows {
                rows,
                offset,
                batch_size,
                cancel_state,
                exhausted,
            } => {
                if *exhausted {
                    return Poll::Ready(None);
                }
                if cancel_state.as_ref().is_some_and(|st| st.take_armed()) {
                    *exhausted = true;
                    return Poll::Ready(Some(Err(TransportError::Cancelled)));
                }
                if *offset >= rows.len() {
                    *exhausted = true;
                    return Poll::Ready(None);
                }
                let end = (*offset).saturating_add(*batch_size).min(rows.len());
                let chunk = &rows[*offset..end];
                *offset = end;
                if *offset >= rows.len() {
                    *exhausted = true;
                }
                match rows_to_record_batch(schema, chunk) {
                    Ok(batch) => Poll::Ready(Some(Ok(batch))),
                    Err(err) => {
                        *exhausted = true;
                        Poll::Ready(Some(Err(mssql_error_to_transport(err))))
                    }
                }
            }
        }
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.cancel.as_ref().map(Arc::clone)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_ipc::reader::StreamReader;
    use tiberius::numeric::Numeric;
    use vertebra_db::arrow_shm::{SHM_ARROW_MAGIC, ShmArrowFrameHeader};

    use super::*;

    fn two_row_result() -> MssqlQueryResult {
        MssqlQueryResult {
            columns: vec![
                MssqlColumnMeta::new("id", ColumnType::Int8),
                MssqlColumnMeta::new("amount", ColumnType::Decimaln),
                MssqlColumnMeta::new("active", ColumnType::Bit),
            ],
            rows: vec![
                vec![
                    MssqlCellValue::Int64(1),
                    MssqlCellValue::Decimal(Numeric::new_with_scale(1999, 2)),
                    MssqlCellValue::Bool(true),
                ],
                vec![
                    MssqlCellValue::Int64(2),
                    MssqlCellValue::Null,
                    MssqlCellValue::Bool(false),
                ],
            ],
            rows_affected: 2,
            extra_sets: Vec::new(),
        }
    }

    #[test]
    fn mssql_query_result_below_threshold_rows_stays_inline() {
        let res = two_row_result();
        let ArrowIpcDelivery::Inline {
            ipc_bytes,
            row_count,
            columns,
        } = query_result_to_arrow(&res, 3).expect("inline Arrow")
        else {
            panic!("2 rows with threshold_rows=3 must be delivered inline");
        };
        assert_eq!(row_count, 2);
        assert_eq!(columns, ["id", "amount", "active"]);
        let mut reader =
            StreamReader::try_new(Cursor::new(ipc_bytes), None).expect("open Arrow StreamReader");
        assert_eq!(reader.next().unwrap().expect("first batch").num_rows(), 2);

        assert!(matches!(
            query_result_to_arrow(&res, 2).expect("shm Arrow"),
            ArrowIpcDelivery::Shm { row_count: 2, .. }
        ));
    }

    #[test]
    fn mssql_query_result_materializes_into_vtbarrow_shm_region() {
        let res = two_row_result();
        let ArrowIpcDelivery::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } = query_result_to_arrow(&res, 0).expect("materialize VTBARROW")
        else {
            panic!("threshold_rows=0 must always use shared memory");
        };
        assert!(shm_name.starts_with("/vtb-ms-"));
        assert_eq!(row_count, 2);
        assert!(byte_len > 0);

        // SAFETY: `region` is exclusively owned by this test with no concurrent writers.
        let raw = unsafe { region.as_slice() };
        let header = ShmArrowFrameHeader::from_slice(raw).expect("decode header");
        assert_eq!(&header.magic, SHM_ARROW_MAGIC);
        let ipc_slice = &raw[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + byte_len];

        let mut reader =
            StreamReader::try_new(Cursor::new(ipc_slice), None).expect("open Arrow StreamReader");
        let batch = reader.next().unwrap().expect("read first batch");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 3);
    }

    fn assert_mssql_stream_send_unpin<T: ArrowStreamSource + Send + Unpin>() {}

    #[tokio::test]
    async fn mssql_arrow_stream_multi_batch_zero_row_and_cancel() {
        use vertebra_db::ArrowStreamSourceExt;

        assert_mssql_stream_send_unpin::<MssqlArrowStream>();

        let mut res = two_row_result();
        res.rows.push(vec![
            MssqlCellValue::Int64(3),
            MssqlCellValue::Decimal(Numeric::new_with_scale(450, 2)),
            MssqlCellValue::Bool(true),
        ]);

        let mut stream = MssqlArrowStream::from_query_result(res.clone(), 2, None);
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "amount");
        assert_eq!(schema.field(1).data_type(), &DataType::Decimal128(4, 2));
        assert_eq!(schema.field(2).name(), "active");
        assert_eq!(schema.field(2).data_type(), &DataType::Boolean);

        let b1 = stream.next_batch().await.expect("batch 1").expect("ok");
        assert_eq!(b1.num_rows(), 2);
        let b2 = stream.next_batch().await.expect("batch 2").expect("ok");
        assert_eq!(b2.num_rows(), 1);
        assert!(stream.next_batch().await.is_none());
        assert!(stream.next_batch().await.is_none());

        // Zero-row query preserves schema (metadata-less decimal falls back to Decimal128(38, 0)).
        let mut empty = MssqlArrowStream::from_rows(&res.columns, Vec::new(), 4, None);
        let empty_schema = empty.schema();
        assert_eq!(
            empty_schema.field(1).data_type(),
            &DataType::Decimal128(38, 0)
        );
        assert!(empty.next_batch().await.is_none());
        assert_eq!(empty.schema(), empty_schema);

        // Native MssqlCancelState / MssqlCancelHandle interrupts streaming cleanly.
        let state = Arc::new(MssqlCancelState::new());
        let mut cancel_stream =
            MssqlArrowStream::from_query_result(res, 1, None).with_cancel_state(state);
        assert_eq!(
            cancel_stream
                .next_batch()
                .await
                .unwrap()
                .unwrap()
                .num_rows(),
            1
        );
        cancel_stream
            .cancel_handle()
            .expect("cancel handle")
            .cancel()
            .await
            .expect("cancel ok");
        let err = cancel_stream.next_batch().await.unwrap().unwrap_err();
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));
        assert!(cancel_stream.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn mssql_arrow_stream_channel_and_error_mapping() {
        use vertebra_db::ArrowStreamSourceExt;

        let res = two_row_result();
        let schema = build_arrow_schema(&res.columns, &res.rows);
        let batch = rows_to_record_batch(Arc::clone(&schema), &res.rows).unwrap();
        let state = Arc::new(MssqlCancelState::new());
        let cancel: Arc<dyn CancelHandle> = Arc::new(MssqlCancelHandle::new(Arc::clone(&state)));

        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(batch)).await.unwrap();
        tx.send(Err(mssql_error_to_transport(MssqlError::from_tds_code(
            3617,
            16,
            1,
            "query cancelled",
        ))))
        .await
        .unwrap();
        drop(tx);

        let mut stream: Box<dyn ArrowStreamSource> = Box::new(MssqlArrowStream::from_channel(
            Arc::clone(&schema),
            rx,
            Some(cancel),
        ));
        assert_eq!(stream.schema(), schema);
        stream
            .cancel_handle()
            .expect("cancel handle")
            .cancel()
            .await
            .unwrap();
        assert!(state.take_armed());

        assert_eq!(stream.next_batch().await.unwrap().unwrap().num_rows(), 2);
        assert!(matches!(
            stream.next_batch().await.unwrap().unwrap_err(),
            TransportError::Cancelled
        ));
        assert!(stream.next_batch().await.is_none());

        assert!(matches!(
            mssql_error_to_transport(MssqlError::cancelled("user cancel")),
            TransportError::Cancelled
        ));
        assert!(matches!(
            mssql_error_to_transport(MssqlError::new(
                MssqlErrorKind::ConnectionFailure,
                "connection closed by peer",
                Some("08006"),
                None,
                true,
            )),
            TransportError::Closed
        ));
        assert!(matches!(
            mssql_error_to_transport(MssqlError::new(
                MssqlErrorKind::ConnectionFailure,
                "tcp reset",
                Some("08006"),
                None,
                true,
            )),
            TransportError::Io(_)
        ));
        assert!(matches!(
            mssql_error_to_transport(MssqlError::data("schema conversion failed")),
            TransportError::InvalidConfig(_)
        ));
        assert!(matches!(
            mssql_error_to_transport(MssqlError::config("bad host")),
            TransportError::InvalidConfig(_)
        ));
    }

    #[test]
    fn decimal_export_preserves_precision_scale_negatives_nulls_and_rescales() {
        use arrow_array::{Array, cast::AsArray, types::Decimal128Type};

        let cols = vec![
            MssqlColumnMeta::new("inferred", ColumnType::Decimaln),
            MssqlColumnMeta::new("declared", ColumnType::Numericn).with_decimal_meta(18, 4),
        ];
        let rows = vec![
            vec![
                MssqlCellValue::Decimal(Numeric::new_with_scale(1234, 2)),
                MssqlCellValue::Decimal(Numeric::new_with_scale(1234, 2)),
            ],
            vec![
                MssqlCellValue::Decimal(Numeric::new_with_scale(-5, 4)),
                MssqlCellValue::Decimal(Numeric::new_with_scale(-500, 6)),
            ],
            vec![MssqlCellValue::Null, MssqlCellValue::Null],
            vec![
                MssqlCellValue::Decimal(Numeric::new_with_scale(0, 0)),
                MssqlCellValue::Decimal(Numeric::new_with_scale(0, 2)),
            ],
        ];

        let schema = build_arrow_schema(&cols, &rows);
        assert_eq!(schema.field(0).data_type(), &DataType::Decimal128(6, 4));
        assert_eq!(schema.field(1).data_type(), &DataType::Decimal128(18, 4));

        let batch = rows_to_record_batch(schema, &rows).expect("build decimal batch");
        let inferred = batch.column(0).as_primitive::<Decimal128Type>();
        assert_eq!(inferred.value(0), 123_400);
        assert_eq!(inferred.value(1), -5);
        assert!(inferred.is_null(2));
        assert_eq!(inferred.value(3), 0);

        let declared = batch.column(1).as_primitive::<Decimal128Type>();
        assert_eq!(declared.value(0), 123_400);
        assert_eq!(declared.value(1), -5);
        assert!(declared.is_null(2));
        assert_eq!(declared.value(3), 0);
    }

    #[test]
    fn decimal_export_max_38_precision_and_scale_38() {
        use arrow_array::{cast::AsArray, types::Decimal128Type};

        let max_38_nines: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
        let cols = vec![
            MssqlColumnMeta::new("max_int", ColumnType::Decimaln).with_decimal_meta(38, 0),
            MssqlColumnMeta::new("max_frac", ColumnType::Numericn).with_decimal_meta(38, 38),
            MssqlColumnMeta::new("inferred_frac", ColumnType::Decimaln),
        ];
        let rows = vec![
            vec![
                MssqlCellValue::Decimal(Numeric::new_with_scale(max_38_nines, 0)),
                MssqlCellValue::Decimal(Numeric::new_with_scale(max_38_nines, 38)),
                MssqlCellValue::Decimal(Numeric::new_with_scale(-max_38_nines, 38)),
            ],
            vec![
                MssqlCellValue::Decimal(Numeric::new_with_scale(-max_38_nines, 0)),
                MssqlCellValue::Decimal(Numeric::new_with_scale(-1, 38)),
                MssqlCellValue::Decimal(Numeric::new_with_scale(0, 0)),
            ],
        ];

        let schema = build_arrow_schema(&cols, &rows);
        assert_eq!(schema.field(0).data_type(), &DataType::Decimal128(38, 0));
        assert_eq!(schema.field(1).data_type(), &DataType::Decimal128(38, 38));
        assert_eq!(schema.field(2).data_type(), &DataType::Decimal128(38, 38));

        let batch = rows_to_record_batch(schema, &rows).expect("build max-38 batch");
        let c0 = batch.column(0).as_primitive::<Decimal128Type>();
        assert_eq!(c0.value(0), max_38_nines);
        assert_eq!(c0.value(1), -max_38_nines);

        let c1 = batch.column(1).as_primitive::<Decimal128Type>();
        assert_eq!(c1.value(0), max_38_nines);
        assert_eq!(c1.value(1), -1);

        let c2 = batch.column(2).as_primitive::<Decimal128Type>();
        assert_eq!(c2.value(0), -max_38_nines);
        assert_eq!(c2.value(1), 0);
    }

    #[test]
    fn decimal_export_empty_and_all_null_fallback() {
        use arrow_array::Array;

        let cols = vec![
            MssqlColumnMeta::new("declared", ColumnType::Decimaln).with_decimal_meta(10, 2),
            MssqlColumnMeta::new("metadata_less", ColumnType::Numericn),
        ];

        let empty_schema = build_arrow_schema(&cols, &[]);
        assert_eq!(
            empty_schema.field(0).data_type(),
            &DataType::Decimal128(10, 2)
        );
        assert_eq!(
            empty_schema.field(1).data_type(),
            &DataType::Decimal128(38, 0)
        );
        let empty_batch = rows_to_record_batch(empty_schema, &[]).expect("empty decimal batch");
        assert_eq!(empty_batch.num_rows(), 0);

        let null_rows = vec![
            vec![MssqlCellValue::Null, MssqlCellValue::Null],
            vec![MssqlCellValue::Null, MssqlCellValue::Null],
        ];
        let null_schema = build_arrow_schema(&cols, &null_rows);
        assert_eq!(
            null_schema.field(0).data_type(),
            &DataType::Decimal128(10, 2)
        );
        assert_eq!(
            null_schema.field(1).data_type(),
            &DataType::Decimal128(38, 0)
        );
        let null_batch = rows_to_record_batch(null_schema, &null_rows).expect("all-null batch");
        assert_eq!(null_batch.num_rows(), 2);
        assert_eq!(null_batch.column(0).null_count(), 2);
        assert_eq!(null_batch.column(1).null_count(), 2);
    }

    #[test]
    fn decimal_export_rejects_overflow_and_lossy_downscale() {
        let cols_overflow =
            vec![MssqlColumnMeta::new("small", ColumnType::Decimaln).with_decimal_meta(3, 0)];
        let overflow_rows = vec![vec![MssqlCellValue::Decimal(Numeric::new_with_scale(
            1000, 0,
        ))]];
        let overflow_schema = build_arrow_schema(&cols_overflow, &overflow_rows);
        let err = rows_to_record_batch(overflow_schema, &overflow_rows)
            .expect_err("precision overflow must return Data error");
        assert_eq!(err.kind, MssqlErrorKind::Data);

        let cols_lossy =
            vec![MssqlColumnMeta::new("two_dp", ColumnType::Decimaln).with_decimal_meta(10, 2)];
        let lossy_rows = vec![vec![MssqlCellValue::Decimal(Numeric::new_with_scale(
            12345, 3,
        ))]];
        let lossy_schema = build_arrow_schema(&cols_lossy, &lossy_rows);
        let err = rows_to_record_batch(lossy_schema, &lossy_rows)
            .expect_err("lossy fractional truncation must return Data error");
        assert_eq!(err.kind, MssqlErrorKind::Data);

        let cols_scale_overflow =
            vec![MssqlColumnMeta::new("scale38", ColumnType::Decimaln).with_decimal_meta(38, 38)];
        let scale_overflow_rows =
            vec![vec![MssqlCellValue::Decimal(Numeric::new_with_scale(1, 0))]];
        let scale_overflow_schema = build_arrow_schema(&cols_scale_overflow, &scale_overflow_rows);
        let err = rows_to_record_batch(scale_overflow_schema, &scale_overflow_rows)
            .expect_err("1.0 rescaled to Decimal128(38, 38) must return Data error");
        assert_eq!(err.kind, MssqlErrorKind::Data);

        let mul_overflow_rows = vec![vec![MssqlCellValue::Decimal(Numeric::new_with_scale(4, 0))]];
        let mul_overflow_schema = build_arrow_schema(&cols_scale_overflow, &mul_overflow_rows);
        let err = rows_to_record_batch(mul_overflow_schema, &mul_overflow_rows)
            .expect_err("4 rescaled to Decimal128(38, 38) must hit checked_mul overflow");
        assert_eq!(err.kind, MssqlErrorKind::Data);

        let cols_i128_min =
            vec![MssqlColumnMeta::new("i128_min", ColumnType::Decimaln).with_decimal_meta(38, 0)];
        let i128_min_rows = vec![vec![MssqlCellValue::Decimal(Numeric::new_with_scale(
            i128::MIN,
            0,
        ))]];
        let i128_min_schema = build_arrow_schema(&cols_i128_min, &i128_min_rows);
        let err = rows_to_record_batch(i128_min_schema, &i128_min_rows)
            .expect_err("i128::MIN exceeds Decimal128(38, 0) precision and must return Data error");
        assert_eq!(err.kind, MssqlErrorKind::Data);
    }

    #[test]
    fn decimal_export_invalid_declared_meta_falls_back_and_negative_schema_scale_rejected() {
        let cols = vec![
            MssqlColumnMeta::new("zero_prec", ColumnType::Decimaln).with_decimal_meta(0, 0),
            MssqlColumnMeta::new("scale_gt_prec", ColumnType::Numericn).with_decimal_meta(5, 6),
        ];
        let rows = vec![vec![
            MssqlCellValue::Decimal(Numeric::new_with_scale(1234, 2)),
            MssqlCellValue::Decimal(Numeric::new_with_scale(-75, 1)),
        ]];
        let schema = build_arrow_schema(&cols, &rows);
        assert_eq!(schema.field(0).data_type(), &DataType::Decimal128(4, 2));
        assert_eq!(schema.field(1).data_type(), &DataType::Decimal128(2, 1));

        let empty_schema = build_arrow_schema(&cols, &[]);
        assert_eq!(
            empty_schema.field(0).data_type(),
            &DataType::Decimal128(38, 0)
        );
        assert_eq!(
            empty_schema.field(1).data_type(),
            &DataType::Decimal128(38, 0)
        );

        let neg_scale_schema = Arc::new(Schema::new(vec![Field::new(
            "neg_scale",
            DataType::Decimal128(10, -1),
            true,
        )]));
        let err = rows_to_record_batch(
            neg_scale_schema,
            &[vec![MssqlCellValue::Decimal(Numeric::new_with_scale(
                10, 0,
            ))]],
        )
        .expect_err("Decimal128(10, -1) must be rejected as Data error");
        assert_eq!(err.kind, MssqlErrorKind::Data);
    }

    #[test]
    fn time64_nanosecond_export_preserves_subsecond_and_nulls() {
        use arrow_array::{Array, cast::AsArray, types::Time64NanosecondType};

        let cols = vec![MssqlColumnMeta::new("event_time", ColumnType::Timen)];
        let t_midnight = NaiveTime::from_hms_nano_opt(0, 0, 0, 0).expect("midnight");
        let t_midday = NaiveTime::from_hms_nano_opt(12, 34, 56, 123_456_700).expect("midday");
        let t_max = NaiveTime::from_hms_nano_opt(23, 59, 59, 999_999_900).expect("max time7");
        let t_leap = NaiveTime::from_hms_nano_opt(23, 59, 59, 1_500_000_000).expect("leap");

        let rows = vec![
            vec![MssqlCellValue::Time(t_midnight)],
            vec![MssqlCellValue::Time(t_midday)],
            vec![MssqlCellValue::Time(t_max)],
            vec![MssqlCellValue::Null],
            vec![MssqlCellValue::Time(t_leap)],
        ];

        let schema = build_arrow_schema(&cols, &rows);
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Time64(TimeUnit::Nanosecond)
        );
        let batch = rows_to_record_batch(schema, &rows).expect("time batch");
        let arr = batch.column(0).as_primitive::<Time64NanosecondType>();
        assert_eq!(arr.value(0), 0);
        assert_eq!(arr.value(1), 45_296_123_456_700);
        assert_eq!(arr.value(2), 86_399_999_999_900);
        assert!(arr.is_null(3));
        assert_eq!(arr.value(4), 86_399_999_999_999);
    }

    #[test]
    fn guid_export_emits_fixed_size_binary_16_with_arrow_uuid_metadata() {
        use arrow_array::{Array, cast::AsArray};
        use uuid::Uuid;

        let u1 = Uuid::parse_str("01020304-0506-0708-090a-0b0c0d0e0f10").expect("u1");
        let u2 = Uuid::parse_str("f1e2d3c4-b5a6-9788-7766-554433221100").expect("u2");
        let cols = vec![MssqlColumnMeta::new("item_id", ColumnType::Guid)];
        let rows = vec![
            vec![MssqlCellValue::Uuid(u1)],
            vec![MssqlCellValue::Null],
            vec![MssqlCellValue::Uuid(u2)],
        ];

        let schema = build_arrow_schema(&cols, &rows);
        let field = schema.field(0);
        assert_eq!(field.data_type(), &DataType::FixedSizeBinary(16));
        assert_eq!(
            field.metadata().get(ARROW_EXTENSION_NAME_KEY),
            Some(&ARROW_UUID_EXTENSION_NAME.to_string())
        );

        let batch = rows_to_record_batch(schema, &rows).expect("guid batch");
        let arr = batch.column(0).as_fixed_size_binary();
        assert_eq!(arr.value(0), u1.as_bytes());
        assert!(arr.is_null(1));
        assert_eq!(arr.value(2), u2.as_bytes());

        let empty_schema = build_arrow_schema(&cols, &[]);
        assert_eq!(
            empty_schema.field(0).data_type(),
            &DataType::FixedSizeBinary(16)
        );
        assert_eq!(
            empty_schema
                .field(0)
                .metadata()
                .get(ARROW_EXTENSION_NAME_KEY),
            Some(&ARROW_UUID_EXTENSION_NAME.to_string())
        );
        let empty_batch = rows_to_record_batch(empty_schema, &[]).expect("empty guid batch");
        assert_eq!(empty_batch.num_rows(), 0);
    }

    #[test]
    fn variant_sample_inference_exports_typed_decimal_time_uuid() {
        use arrow_array::{cast::AsArray, types::Decimal128Type, types::Time64NanosecondType};
        use uuid::Uuid;

        let u = Uuid::parse_str("11223344-5566-7788-99aa-bbccddeeff00").expect("uuid");
        let t = NaiveTime::from_hms_nano_opt(8, 15, 30, 500_000_100).expect("time");
        let cols = vec![
            MssqlColumnMeta::new("v_dec", ColumnType::SSVariant),
            MssqlColumnMeta::new("v_time", ColumnType::Null),
            MssqlColumnMeta::new("v_uuid", ColumnType::Udt),
        ];
        let rows = vec![
            vec![
                MssqlCellValue::Null,
                MssqlCellValue::Null,
                MssqlCellValue::Null,
            ],
            vec![
                MssqlCellValue::Decimal(Numeric::new_with_scale(-4275, 2)),
                MssqlCellValue::Time(t),
                MssqlCellValue::Uuid(u),
            ],
        ];

        let schema = build_arrow_schema(&cols, &rows);
        assert_eq!(schema.field(0).data_type(), &DataType::Decimal128(4, 2));
        assert_eq!(
            schema.field(1).data_type(),
            &DataType::Time64(TimeUnit::Nanosecond)
        );
        assert_eq!(schema.field(2).data_type(), &DataType::FixedSizeBinary(16));
        assert_eq!(
            schema.field(2).metadata().get(ARROW_EXTENSION_NAME_KEY),
            Some(&ARROW_UUID_EXTENSION_NAME.to_string())
        );

        let batch = rows_to_record_batch(schema, &rows).expect("variant batch");
        assert_eq!(
            batch.column(0).as_primitive::<Decimal128Type>().value(1),
            -4275
        );
        assert_eq!(
            batch
                .column(1)
                .as_primitive::<Time64NanosecondType>()
                .value(1),
            29_730_500_000_100
        );
        assert_eq!(
            batch.column(2).as_fixed_size_binary().value(1),
            u.as_bytes()
        );
    }

    #[test]
    fn typed_columns_reject_mismatched_variants_and_non_16_byte_uuid_bytes() {
        let dec_schema = build_arrow_schema(
            &[MssqlColumnMeta::new("d", ColumnType::Decimaln).with_decimal_meta(10, 2)],
            &[],
        );
        let err = rows_to_record_batch(dec_schema, &[vec![MssqlCellValue::String("12.34".into())]])
            .expect_err("String in Decimal128 column must error");
        assert_eq!(err.kind, MssqlErrorKind::Data);

        let time_schema = build_arrow_schema(&[MssqlColumnMeta::new("t", ColumnType::Timen)], &[]);
        let err = rows_to_record_batch(time_schema, &[vec![MssqlCellValue::Int64(123)]])
            .expect_err("Int64 in Time64(Nanosecond) column must error");
        assert_eq!(err.kind, MssqlErrorKind::Data);

        let guid_schema = build_arrow_schema(&[MssqlColumnMeta::new("g", ColumnType::Guid)], &[]);
        let valid_raw = vec![0xABu8; 16];
        let valid_batch = rows_to_record_batch(
            Arc::clone(&guid_schema),
            &[vec![MssqlCellValue::Bytes(valid_raw.clone())]],
        )
        .expect("16-byte Bytes in FixedSizeBinary(16) must be accepted");
        assert_eq!(
            arrow_array::cast::AsArray::as_fixed_size_binary(valid_batch.column(0).as_ref())
                .value(0),
            valid_raw.as_slice()
        );

        let err_short = rows_to_record_batch(
            Arc::clone(&guid_schema),
            &[vec![MssqlCellValue::Bytes(vec![1, 2, 3])]],
        )
        .expect_err("3-byte Bytes in FixedSizeBinary(16) must error");
        assert_eq!(err_short.kind, MssqlErrorKind::Data);

        let err_long = rows_to_record_batch(
            Arc::clone(&guid_schema),
            &[vec![MssqlCellValue::Bytes(vec![0; 17])]],
        )
        .expect_err("17-byte Bytes in FixedSizeBinary(16) must error");
        assert_eq!(err_long.kind, MssqlErrorKind::Data);

        let err_variant = rows_to_record_batch(
            guid_schema,
            &[vec![MssqlCellValue::String(
                "01020304-0506-0708-090a-0b0c0d0e0f10".into(),
            )]],
        )
        .expect_err("String in FixedSizeBinary(16) must error");
        assert_eq!(err_variant.kind, MssqlErrorKind::Data);
    }
}
