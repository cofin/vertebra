//! Streaming `VTBARROW` POSIX shared-memory Arrow IPC exporter for `vertebra-sybase`.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
    Time64MicrosecondArray, TimestampMicrosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{Datelike, Timelike};
use tokio::sync::mpsc;
use vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow;
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::arrow_shm::{ArrowIpcDelivery, ShmArrowFrameHeader, ThresholdArrowBatchWriter};
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, ChannelArrowStreamSource, TransportError,
    VecArrowStreamSource,
};

use crate::codecs::{SybaseCellValue, SybaseColumnMeta, SybaseDecimal, SybaseTypeId};
use crate::errors::{SybaseError, SybaseErrorKind};
use crate::transport::SybaseCancelHandle;

/// Default initial byte capacity (`64 KiB`) for Sybase `VTBARROW` Arrow shared-memory segments.
pub const DEFAULT_SYBASE_ARROW_SHM_CAPACITY: usize = 64 * 1024;

/// POSIX shared-memory name prefix for Sybase `VTBARROW` segments (`/vtb-sy-<pid>-<seq>`).
pub const SYBASE_SHM_PREFIX: &str = "/vtb-sy";

const UNIX_EPOCH_CE_DAYS: i32 = 719_163;

/// Map a Sybase column descriptor to its canonical Arrow [`DataType`].
pub fn column_to_arrow_data_type(col: &SybaseColumnMeta) -> DataType {
    match col.data_type {
        SybaseTypeId::Bit => DataType::Boolean,
        SybaseTypeId::Int1 => DataType::UInt8,
        SybaseTypeId::SInt1 => DataType::Int8,
        SybaseTypeId::Int2 => DataType::Int16,
        SybaseTypeId::Int4 => DataType::Int32,
        SybaseTypeId::Int8 | SybaseTypeId::IntN => DataType::Int64,
        SybaseTypeId::UInt2 => DataType::UInt16,
        SybaseTypeId::UInt4 => DataType::UInt32,
        SybaseTypeId::UInt8 | SybaseTypeId::UIntN => DataType::UInt64,
        SybaseTypeId::Flt4 => DataType::Float32,
        SybaseTypeId::Flt8 | SybaseTypeId::FltN => DataType::Float64,
        SybaseTypeId::NumericN | SybaseTypeId::DecimalN => {
            let precision = col.precision.clamp(1, 38);
            let scale = col.scale.min(precision) as i8;
            DataType::Decimal128(precision, scale)
        }
        SybaseTypeId::Money | SybaseTypeId::MoneyN => DataType::Decimal128(19, 4),
        SybaseTypeId::Money4 => DataType::Decimal128(10, 4),
        SybaseTypeId::Date | SybaseTypeId::DateN => DataType::Date32,
        SybaseTypeId::Time | SybaseTypeId::TimeN | SybaseTypeId::BigTimeN => {
            DataType::Time64(TimeUnit::Microsecond)
        }
        SybaseTypeId::DateTime
        | SybaseTypeId::DateTime4
        | SybaseTypeId::DateTimeN
        | SybaseTypeId::BigDateTimeN => DataType::Timestamp(TimeUnit::Microsecond, None),
        SybaseTypeId::LongBinary if col.is_unicode_binary() => DataType::Utf8,
        SybaseTypeId::Image if col.is_unitext_image() => DataType::Utf8,
        SybaseTypeId::Binary
        | SybaseTypeId::VarBinary
        | SybaseTypeId::LongBinary
        | SybaseTypeId::Image => DataType::Binary,
        SybaseTypeId::Char
        | SybaseTypeId::VarChar
        | SybaseTypeId::LongChar
        | SybaseTypeId::Text
        | SybaseTypeId::UniText
        | SybaseTypeId::Null => DataType::Utf8,
    }
}

/// Build an Arrow [`Schema`] from Sybase column metadata, preserving column labels, names, and nullability.
pub fn build_arrow_schema(columns: &[SybaseColumnMeta]) -> Arc<Schema> {
    let fields: Vec<Field> = columns
        .iter()
        .enumerate()
        .map(|(idx, col)| {
            let name = if !col.label.is_empty() {
                col.label.clone()
            } else if !col.name.is_empty() {
                col.name.clone()
            } else {
                format!("col_{idx}")
            };
            Field::new(name, column_to_arrow_data_type(col), col.nullable)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

fn rescale_decimal(dec: &SybaseDecimal, target_scale: i8) -> Result<i128, SybaseError> {
    let current = i16::from(dec.scale);
    let target = i16::from(target_scale);
    if current == target {
        return Ok(dec.mantissa);
    }
    if target > current {
        let diff = u32::try_from(target - current)
            .map_err(|_| SybaseError::data("decimal target scale overflow"))?;
        let factor = 10_i128
            .checked_pow(diff)
            .ok_or_else(|| SybaseError::data("decimal rescale factor overflow"))?;
        dec.mantissa
            .checked_mul(factor)
            .ok_or_else(|| SybaseError::data("decimal mantissa rescale overflow"))
    } else {
        let diff = u32::try_from(current - target)
            .map_err(|_| SybaseError::data("decimal source scale overflow"))?;
        let factor = 10_i128
            .checked_pow(diff)
            .ok_or_else(|| SybaseError::data("decimal rescale divisor overflow"))?;
        if dec.mantissa % factor != 0 {
            return Err(SybaseError::data(format!(
                "lossy decimal rescale from scale {} to {}: nonzero remainder",
                dec.scale, target_scale
            )));
        }
        Ok(dec.mantissa / factor)
    }
}

fn cell_as_string(cell: &SybaseCellValue) -> Option<String> {
    match cell {
        SybaseCellValue::Null => None,
        SybaseCellValue::Bool(b) => Some(b.to_string()),
        SybaseCellValue::Int64(n) => Some(n.to_string()),
        SybaseCellValue::UInt64(n) => Some(n.to_string()),
        SybaseCellValue::Float32(f) => Some(f.to_string()),
        SybaseCellValue::Float64(f) => Some(f.to_string()),
        SybaseCellValue::Decimal(d) => Some(d.format_decimal()),
        SybaseCellValue::String(s) => Some(s.clone()),
        SybaseCellValue::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
        SybaseCellValue::Date(d) => Some(d.to_string()),
        SybaseCellValue::Time(t) => Some(t.to_string()),
        SybaseCellValue::DateTime(dt) => Some(dt.to_string()),
    }
}

/// Convert decoded Sybase rows into a typed Arrow [`RecordBatch`].
///
/// Zero-row slices return `RecordBatch::new_empty(schema)` preserving exact field metadata.
pub fn rows_to_record_batch(
    schema: Arc<Schema>,
    _columns: &[SybaseColumnMeta],
    rows: &[Vec<SybaseCellValue>],
) -> Result<RecordBatch, SybaseError> {
    if rows.is_empty() || schema.fields().is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }

    let num_rows = rows.len();
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let array: ArrayRef = match field.data_type() {
            DataType::Boolean => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Bool(b)) => vals.push(Some(*b)),
                        Some(SybaseCellValue::Int64(n)) => vals.push(Some(*n != 0)),
                        Some(SybaseCellValue::UInt64(n)) => vals.push(Some(*n != 0)),
                        _ => vals.push(None),
                    }
                }
                Arc::new(BooleanArray::from(vals))
            }
            DataType::Int8 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Int64(n)) => {
                            let v = i8::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows i8"))
                            })?;
                            vals.push(Some(v));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(Int8Array::from(vals))
            }
            DataType::Int16 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Int64(n)) => {
                            let v = i16::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows i16"))
                            })?;
                            vals.push(Some(v));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(Int16Array::from(vals))
            }
            DataType::Int32 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Int64(n)) => {
                            let v = i32::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows i32"))
                            })?;
                            vals.push(Some(v));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(Int32Array::from(vals))
            }
            DataType::Int64 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Int64(n)) => vals.push(Some(*n)),
                        Some(SybaseCellValue::Bool(b)) => vals.push(Some(i64::from(*b))),
                        _ => vals.push(None),
                    }
                }
                Arc::new(Int64Array::from(vals))
            }
            DataType::UInt8 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::UInt64(n)) => {
                            let v = u8::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows u8"))
                            })?;
                            vals.push(Some(v));
                        }
                        Some(SybaseCellValue::Int64(n)) => {
                            let v = u8::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows u8"))
                            })?;
                            vals.push(Some(v));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(UInt8Array::from(vals))
            }
            DataType::UInt16 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::UInt64(n)) => {
                            let v = u16::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows u16"))
                            })?;
                            vals.push(Some(v));
                        }
                        Some(SybaseCellValue::Int64(n)) => {
                            let v = u16::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows u16"))
                            })?;
                            vals.push(Some(v));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(UInt16Array::from(vals))
            }
            DataType::UInt32 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::UInt64(n)) => {
                            let v = u32::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows u32"))
                            })?;
                            vals.push(Some(v));
                        }
                        Some(SybaseCellValue::Int64(n)) => {
                            let v = u32::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows u32"))
                            })?;
                            vals.push(Some(v));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(UInt32Array::from(vals))
            }
            DataType::UInt64 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::UInt64(n)) => vals.push(Some(*n)),
                        Some(SybaseCellValue::Int64(n)) => {
                            let v = u64::try_from(*n).map_err(|_| {
                                SybaseError::data(format!("value {n} overflows u64"))
                            })?;
                            vals.push(Some(v));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(UInt64Array::from(vals))
            }
            DataType::Float32 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Float32(f)) => vals.push(Some(*f)),
                        Some(SybaseCellValue::Float64(f)) => vals.push(Some(*f as f32)),
                        _ => vals.push(None),
                    }
                }
                Arc::new(Float32Array::from(vals))
            }
            DataType::Float64 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Float64(f)) => vals.push(Some(*f)),
                        Some(SybaseCellValue::Float32(f)) => vals.push(Some(f64::from(*f))),
                        Some(SybaseCellValue::Int64(n)) => vals.push(Some(*n as f64)),
                        _ => vals.push(None),
                    }
                }
                Arc::new(Float64Array::from(vals))
            }
            DataType::Decimal128(precision, scale) => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Decimal(dec)) => {
                            vals.push(Some(rescale_decimal(dec, *scale)?));
                        }
                        _ => vals.push(None),
                    }
                }
                let arr = Decimal128Array::from(vals)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|e| {
                        SybaseError::data(format!("invalid Arrow Decimal128 array: {e}"))
                    })?;
                Arc::new(arr)
            }
            DataType::Date32 => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Date(d)) => {
                            vals.push(Some(d.num_days_from_ce() - UNIX_EPOCH_CE_DAYS));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(Date32Array::from(vals))
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Time(t)) => {
                            let us = i64::from(t.num_seconds_from_midnight()) * 1_000_000
                                + i64::from(t.nanosecond() / 1_000);
                            vals.push(Some(us));
                        }
                        _ => vals.push(None),
                    }
                }
                Arc::new(Time64MicrosecondArray::from(vals))
            }
            DataType::Timestamp(TimeUnit::Microsecond, tz_opt) => {
                let mut vals = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::DateTime(dt)) => {
                            vals.push(Some(dt.and_utc().timestamp_micros()));
                        }
                        _ => vals.push(None),
                    }
                }
                let arr = TimestampMicrosecondArray::from(vals).with_timezone_opt(tz_opt.clone());
                Arc::new(arr)
            }
            DataType::Binary => {
                let mut vals: Vec<Option<&[u8]>> = Vec::with_capacity(num_rows);
                for row in rows {
                    match row.get(col_idx) {
                        Some(SybaseCellValue::Bytes(b)) => vals.push(Some(b.as_slice())),
                        Some(SybaseCellValue::String(s)) => vals.push(Some(s.as_bytes())),
                        _ => vals.push(None),
                    }
                }
                Arc::new(BinaryArray::from_opt_vec(vals))
            }
            _ => {
                let mut vals: Vec<Option<String>> = Vec::with_capacity(num_rows);
                for row in rows {
                    vals.push(row.get(col_idx).and_then(cell_as_string));
                }
                Arc::new(StringArray::from(vals))
            }
        };
        arrays.push(array);
    }

    RecordBatch::try_new(schema, arrays)
        .map_err(|e| SybaseError::data(format!("failed to construct Arrow RecordBatch: {e}")))
}

/// Bounded streaming exporter writing Sybase rows incrementally into a single Arrow IPC stream.
///
/// Results with fewer than `threshold_rows` rows are delivered inline while they stay below
/// [`MAX_INLINE_ARROW_IPC_BYTES`](vertebra_db::arrow_shm::MAX_INLINE_ARROW_IPC_BYTES).
/// Larger results use an unregistered `VTBARROW` shared-memory segment.
pub struct SybaseArrowStreamExporter {
    writer: ThresholdArrowBatchWriter,
    schema: Arc<Schema>,
    columns: Vec<SybaseColumnMeta>,
    row_buffer: Vec<Vec<SybaseCellValue>>,
    batch_size: usize,
}

impl SybaseArrowStreamExporter {
    /// Open a new streaming exporter with the declared `columns`, bounded `batch_size >= 1`, and
    /// inline limit `threshold_rows` (`0` always uses shared memory).
    pub fn new(
        columns: &[SybaseColumnMeta],
        batch_size: usize,
        threshold_rows: usize,
    ) -> Result<Self, SybaseError> {
        if batch_size == 0 {
            return Err(SybaseError::config(
                "Sybase Arrow stream batch_size must be >= 1",
            ));
        }
        let schema = build_arrow_schema(columns);
        let shm_name = next_shm_name(SYBASE_SHM_PREFIX, '-');
        let writer = ThresholdArrowBatchWriter::create(
            &shm_name,
            DEFAULT_SYBASE_ARROW_SHM_CAPACITY,
            &schema,
            threshold_rows,
        )
        .map_err(SybaseError::protocol)?;

        Ok(Self {
            writer,
            schema,
            columns: columns.to_vec(),
            row_buffer: Vec::with_capacity(batch_size.min(4096)),
            batch_size,
        })
    }

    fn flush_buffered_rows(&mut self) -> Result<(), SybaseError> {
        if self.row_buffer.is_empty() {
            return Ok(());
        }
        let batch =
            rows_to_record_batch(Arc::clone(&self.schema), &self.columns, &self.row_buffer)?;
        self.writer.write(&batch).map_err(SybaseError::protocol)?;
        self.row_buffer.clear();
        Ok(())
    }

    /// Push one decoded row into the bounded buffer, flushing an IPC batch whenever `batch_size` is reached.
    pub fn push_row(&mut self, row: Vec<SybaseCellValue>) -> Result<(), SybaseError> {
        self.row_buffer.push(row);
        if self.row_buffer.len() >= self.batch_size {
            self.flush_buffered_rows()?;
        }
        Ok(())
    }

    /// Return the Arrow [`SchemaRef`] declared for this exporter.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Flush any remaining rows, append the Arrow IPC EOS marker, and return the inline bytes or
    /// the shared-memory segment.
    pub fn finish(mut self) -> Result<ArrowIpcDelivery, SybaseError> {
        self.flush_buffered_rows()?;
        self.writer.finish().map_err(SybaseError::protocol)
    }

    /// Flush this exporter and wrap its emitted batches in a pure-Rust [`SybaseArrowStream`].
    pub fn into_arrow_stream(
        self,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<SybaseArrowStream, TransportError> {
        let delivery = self.finish().map_err(sybase_error_to_transport)?;
        SybaseArrowStream::from_delivery(delivery, cancel)
    }
}

fn map_sybase_error_ref(err: &SybaseError) -> TransportError {
    match err.kind {
        SybaseErrorKind::QueryCancelled => TransportError::Cancelled,
        SybaseErrorKind::ConnectionFailure => {
            if err.message.to_ascii_lowercase().contains("closed") {
                TransportError::Closed
            } else {
                TransportError::Io(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    err.message.clone(),
                ))
            }
        }
        SybaseErrorKind::Interface => TransportError::InvalidConfig(err.message.clone()),
        _ => TransportError::Io(io::Error::other(err.message.clone())),
    }
}

/// Map a [`SybaseError`] into an engine-neutral [`TransportError`].
#[must_use]
pub fn sybase_error_to_transport(err: SybaseError) -> TransportError {
    map_sybase_error_ref(&err)
}

impl CancelHandle for SybaseCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.cancel();
        Box::pin(async { Ok(()) })
    }
}

/// Bounded chunked [`RecordBatch`] builder over [`rows_to_record_batch`].
pub struct SybaseArrowBatchBuilder {
    schema: SchemaRef,
    columns: Vec<SybaseColumnMeta>,
    row_buffer: Vec<Vec<SybaseCellValue>>,
    batch_size: usize,
}

impl SybaseArrowBatchBuilder {
    /// Create a bounded batch builder for `columns` with `batch_size >= 1`.
    pub fn new(columns: &[SybaseColumnMeta], batch_size: usize) -> Result<Self, SybaseError> {
        if batch_size == 0 {
            return Err(SybaseError::config(
                "Sybase Arrow stream batch_size must be >= 1",
            ));
        }
        Ok(Self {
            schema: build_arrow_schema(columns),
            columns: columns.to_vec(),
            row_buffer: Vec::with_capacity(batch_size.min(4_096)),
            batch_size,
        })
    }

    /// Return the Arrow [`SchemaRef`] shared by all batches produced by this builder.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Push one decoded row and return a flushed [`RecordBatch`] whenever `batch_size` is reached.
    pub fn push_row(
        &mut self,
        row: Vec<SybaseCellValue>,
    ) -> Result<Option<RecordBatch>, SybaseError> {
        self.row_buffer.push(row);
        if self.row_buffer.len() >= self.batch_size {
            return self.flush_buffered_rows();
        }
        Ok(None)
    }

    /// Flush any remaining buffered rows into a final [`RecordBatch`], or `Ok(None)` when empty.
    pub fn finish(mut self) -> Result<Option<RecordBatch>, SybaseError> {
        self.flush_buffered_rows()
    }

    fn flush_buffered_rows(&mut self) -> Result<Option<RecordBatch>, SybaseError> {
        if self.row_buffer.is_empty() {
            return Ok(None);
        }
        let batch =
            rows_to_record_batch(Arc::clone(&self.schema), &self.columns, &self.row_buffer)?;
        self.row_buffer.clear();
        Ok(Some(batch))
    }
}

/// Async bounded producer feeding decoded Sybase rows into a [`SybaseArrowStream`].
pub struct SybaseArrowBatchSender {
    builder: SybaseArrowBatchBuilder,
    tx: mpsc::Sender<Result<RecordBatch, TransportError>>,
}

impl SybaseArrowBatchSender {
    /// Push one decoded row, sending a [`RecordBatch`] on the bounded channel whenever
    /// `batch_size` rows accumulate. Returns `Ok(false)` when the consumer has dropped.
    pub async fn push_row(&mut self, row: Vec<SybaseCellValue>) -> Result<bool, TransportError> {
        match self.builder.push_row(row) {
            Ok(Some(batch)) => Ok(self.tx.send(Ok(batch)).await.is_ok()),
            Ok(None) => Ok(true),
            Err(err) => {
                let for_stream = map_sybase_error_ref(&err);
                let for_caller = sybase_error_to_transport(err);
                let _ = self.tx.send(Err(for_stream)).await;
                Err(for_caller)
            }
        }
    }

    /// Flush any remaining buffered rows and close the stream cleanly.
    pub async fn finish(self) -> Result<(), TransportError> {
        let Self { builder, tx } = self;
        match builder.finish() {
            Ok(Some(batch)) => {
                let _ = tx.send(Ok(batch)).await;
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(err) => {
                let for_stream = map_sybase_error_ref(&err);
                let for_caller = sybase_error_to_transport(err);
                let _ = tx.send(Err(for_stream)).await;
                Err(for_caller)
            }
        }
    }

    /// Forward a terminal [`SybaseError`] mapped to [`TransportError`] into the stream.
    pub async fn send_error(self, err: SybaseError) {
        let _ = self.tx.send(Err(sybase_error_to_transport(err))).await;
    }
}

enum SybaseStreamInner {
    Channel(ChannelArrowStreamSource),
    ChunkedRows {
        schema: SchemaRef,
        columns: Vec<SybaseColumnMeta>,
        rows: Vec<Vec<SybaseCellValue>>,
        offset: usize,
        batch_size: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
        exhausted: bool,
    },
    Vec(VecArrowStreamSource),
}

/// Pure-Rust [`ArrowStreamSource`] streaming bounded Arrow [`RecordBatch`] chunks from Sybase
/// results paired with an optional [`CancelHandle`] (such as [`SybaseCancelHandle`]).
pub struct SybaseArrowStream {
    inner: SybaseStreamInner,
}

impl SybaseArrowStream {
    /// Wrap a bounded `RecordBatch` channel paired with an optional [`CancelHandle`].
    #[must_use]
    pub fn from_channel(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        Self {
            inner: SybaseStreamInner::Channel(ChannelArrowStreamSource::new(schema, rx, cancel)),
        }
    }

    /// Create a paired `(SybaseArrowBatchSender, SybaseArrowStream)` backed by a bounded channel
    /// and [`rows_to_record_batch`] chunking.
    pub fn channel(
        columns: &[SybaseColumnMeta],
        batch_size: usize,
        channel_capacity: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<(SybaseArrowBatchSender, Self), TransportError> {
        let builder =
            SybaseArrowBatchBuilder::new(columns, batch_size).map_err(sybase_error_to_transport)?;
        let schema = builder.schema();
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));
        Ok((
            SybaseArrowBatchSender { builder, tx },
            Self::from_channel(schema, rx, cancel),
        ))
    }

    /// Stream decoded Sybase rows lazily in bounded `batch_size` [`RecordBatch`] chunks paired
    /// with an optional [`CancelHandle`].
    pub fn from_rows(
        columns: &[SybaseColumnMeta],
        rows: Vec<Vec<SybaseCellValue>>,
        batch_size: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, TransportError> {
        if batch_size == 0 {
            return Err(TransportError::InvalidConfig(
                "Sybase Arrow stream batch_size must be >= 1".to_string(),
            ));
        }
        let schema = build_arrow_schema(columns);
        let exhausted = rows.is_empty();
        Ok(Self {
            inner: SybaseStreamInner::ChunkedRows {
                schema,
                columns: columns.to_vec(),
                rows,
                offset: 0,
                batch_size,
                cancel,
                exhausted,
            },
        })
    }

    /// Decode a finalized [`ArrowIpcDelivery`] (from [`SybaseArrowStreamExporter::finish`]) into
    /// a [`SybaseArrowStream`], preserving the declared schema on zero-row results.
    pub fn from_delivery(
        delivery: ArrowIpcDelivery,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, TransportError> {
        let decoded = match delivery {
            ArrowIpcDelivery::Inline { ipc_bytes, .. } => decode_arrow_ipc_or_vtbarrow(&ipc_bytes)
                .map_err(|msg| TransportError::Io(io::Error::other(msg)))?,
            ArrowIpcDelivery::Shm {
                byte_len, region, ..
            } => {
                let total_len =
                    ShmArrowFrameHeader::SIZE
                        .checked_add(byte_len)
                        .ok_or_else(|| {
                            TransportError::Io(io::Error::other("VTBARROW frame length overflow"))
                        })?;
                // SAFETY: `region` was finalized by `ThresholdArrowBatchWriter::finish` and stays
                // mapped for the duration of decoding into owned Arrow buffers.
                let slice = unsafe { region.as_slice() };
                if slice.len() < total_len {
                    return Err(TransportError::Io(io::Error::other(
                        "VTBARROW region shorter than declared payload length",
                    )));
                }
                decode_arrow_ipc_or_vtbarrow(&slice[..total_len])
                    .map_err(|msg| TransportError::Io(io::Error::other(msg)))?
            }
        };
        let schema = decoded.schema();
        let mut batches = Vec::new();
        for batch_res in decoded {
            let batch = batch_res.map_err(|err| {
                TransportError::Io(io::Error::other(format!(
                    "failed to decode Sybase Arrow batch: {err}"
                )))
            })?;
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
        let mut vec_src = VecArrowStreamSource::new(schema, batches);
        if let Some(handle) = cancel {
            vec_src = vec_src.with_cancel(handle);
        }
        Ok(Self {
            inner: SybaseStreamInner::Vec(vec_src),
        })
    }
}

impl ArrowStreamSource for SybaseArrowStream {
    fn schema(&self) -> SchemaRef {
        match &self.inner {
            SybaseStreamInner::Channel(src) => src.schema(),
            SybaseStreamInner::ChunkedRows { schema, .. } => Arc::clone(schema),
            SybaseStreamInner::Vec(src) => src.schema(),
        }
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        match &mut self.inner {
            SybaseStreamInner::Channel(src) => Pin::new(src).poll_next_batch(cx),
            SybaseStreamInner::ChunkedRows {
                schema,
                columns,
                rows,
                offset,
                batch_size,
                exhausted,
                ..
            } => {
                if *exhausted || *offset >= rows.len() {
                    *exhausted = true;
                    return Poll::Ready(None);
                }
                let end = (*offset + *batch_size).min(rows.len());
                let res = rows_to_record_batch(Arc::clone(schema), columns, &rows[*offset..end])
                    .map_err(sybase_error_to_transport);
                *offset = end;
                if *offset >= rows.len() || res.is_err() {
                    *exhausted = true;
                }
                Poll::Ready(Some(res))
            }
            SybaseStreamInner::Vec(src) => Pin::new(src).poll_next_batch(cx),
        }
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        match &self.inner {
            SybaseStreamInner::Channel(src) => src.cancel_handle(),
            SybaseStreamInner::ChunkedRows { cancel, .. } => cancel.as_ref().map(Arc::clone),
            SybaseStreamInner::Vec(src) => src.cancel_handle(),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use chrono::{NaiveDate, NaiveTime};
    use vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow;

    use super::*;
    use crate::errors::SybaseErrorKind;

    fn col(name: &str, data_type: SybaseTypeId, nullable: bool) -> SybaseColumnMeta {
        SybaseColumnMeta {
            name: name.to_string(),
            label: name.to_string(),
            catalog: String::new(),
            schema: String::new(),
            table: String::new(),
            status: 0,
            usertype: 0,
            data_type,
            max_len: 0,
            precision: 0,
            scale: 0,
            nullable,
        }
    }

    #[test]
    fn zero_row_stream_preserves_three_typed_fields() {
        let cols = vec![
            col("id", SybaseTypeId::Int4, false),
            col("label", SybaseTypeId::VarChar, true),
            col("flag", SybaseTypeId::Bit, false),
        ];
        let exporter = SybaseArrowStreamExporter::new(&cols, 1024, 0).expect("new exporter");
        let ArrowIpcDelivery::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } = exporter.finish().expect("finish")
        else {
            panic!("threshold_rows=0 must always use shared memory");
        };
        assert!(shm_name.starts_with("/vtb-sy-"));
        assert_eq!(row_count, 0);
        assert!(byte_len > 0);

        // SAFETY: `region` was finalized before reading and stays alive for this slice borrow.
        let bytes = unsafe { &region.as_slice()[..16 + byte_len] };
        let decoded = decode_arrow_ipc_or_vtbarrow(bytes).expect("decode vtbarrow");
        let schema = decoded.schema();
        let batches: Vec<RecordBatch> = decoded.map(|r| r.expect("batch")).collect();
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert!(!schema.field(0).is_nullable());
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert!(schema.field(1).is_nullable());
        assert_eq!(schema.field(2).data_type(), &DataType::Boolean);
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 0);
    }

    #[test]
    fn money_column_exports_exact_decimal128_19_4() {
        let cols = vec![col("amt", SybaseTypeId::Money, false)];
        let schema = build_arrow_schema(&cols);
        let batch = rows_to_record_batch(
            schema,
            &cols,
            &[vec![SybaseCellValue::Decimal(
                SybaseDecimal::new(-1_234_500, 19, 4).unwrap(),
            )]],
        )
        .expect("batch");
        assert_eq!(
            batch.schema().field(0).data_type(),
            &DataType::Decimal128(19, 4)
        );
        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("Decimal128Array");
        assert_eq!(arr.value(0), -1_234_500);
    }

    #[test]
    fn temporal_columns_map_to_date32_time64_and_timestamp() {
        let cols = vec![
            col("d", SybaseTypeId::Date, false),
            col("bt", SybaseTypeId::BigTimeN, true),
            col("bdt", SybaseTypeId::BigDateTimeN, true),
        ];
        let schema = build_arrow_schema(&cols);
        assert_eq!(schema.field(0).data_type(), &DataType::Date32);
        assert_eq!(
            schema.field(1).data_type(),
            &DataType::Time64(TimeUnit::Microsecond)
        );
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );

        let d = NaiveDate::from_ymd_opt(2026, 12, 5).unwrap();
        let t = NaiveTime::from_hms_micro_opt(12, 34, 56, 123_456).unwrap();
        let dt = d.and_time(t);
        let batch = rows_to_record_batch(
            schema,
            &cols,
            &[vec![
                SybaseCellValue::Date(d),
                SybaseCellValue::Time(t),
                SybaseCellValue::DateTime(dt),
            ]],
        )
        .expect("temporal batch");
        assert_eq!(batch.num_rows(), 1);
    }

    #[test]
    fn streaming_five_rows_with_batch_size_two_writes_three_batches() {
        let cols = vec![col("n", SybaseTypeId::Int4, false)];
        let mut exporter = SybaseArrowStreamExporter::new(&cols, 2, 0).expect("exporter");
        for i in 1..=5_i64 {
            exporter
                .push_row(vec![SybaseCellValue::Int64(i)])
                .expect("push row");
            assert!(exporter.row_buffer.len() < 2);
        }
        let ArrowIpcDelivery::Shm {
            byte_len,
            row_count,
            region,
            ..
        } = exporter.finish().expect("finish")
        else {
            panic!("threshold_rows=0 must always use shared memory");
        };
        assert_eq!(row_count, 5);

        // SAFETY: `region` was finalized and holds `16 + byte_len` valid bytes.
        let bytes = unsafe { &region.as_slice()[..16 + byte_len] };
        let decoded = decode_arrow_ipc_or_vtbarrow(bytes).expect("decode");
        let batches: Vec<RecordBatch> = decoded.map(|r| r.expect("batch")).collect();
        let counts: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(counts, vec![2, 2, 1]);
    }

    #[test]
    fn zero_batch_size_returns_interface_error() {
        let cols = vec![col("n", SybaseTypeId::Int4, false)];
        let err = SybaseArrowStreamExporter::new(&cols, 0, 0)
            .err()
            .expect("zero batch size must fail");
        assert_eq!(err.kind, SybaseErrorKind::Interface);
    }

    #[test]
    fn shm_name_uses_sybase_prefix() {
        let name = next_shm_name(SYBASE_SHM_PREFIX, '-');
        assert!(name.starts_with("/vtb-sy-"));
    }

    #[test]
    fn rescale_decimal_accepts_exact_and_rejects_lossy_and_overflow() {
        let mut dec_col = col("price", SybaseTypeId::DecimalN, true);
        dec_col.precision = 10;
        dec_col.scale = 2;
        let cols = vec![dec_col];
        let schema = build_arrow_schema(&cols);

        let batch = rows_to_record_batch(
            Arc::clone(&schema),
            &cols,
            &[
                vec![SybaseCellValue::Decimal(
                    SybaseDecimal::new(1230, 10, 3).unwrap(),
                )],
                vec![SybaseCellValue::Decimal(
                    SybaseDecimal::new(-1230, 10, 3).unwrap(),
                )],
                vec![SybaseCellValue::Decimal(
                    SybaseDecimal::new(0, 10, 4).unwrap(),
                )],
                vec![SybaseCellValue::Decimal(
                    SybaseDecimal::new(456, 10, 2).unwrap(),
                )],
                vec![SybaseCellValue::Null],
            ],
        )
        .expect("exact downscale, zero, unchanged scale, and null must succeed");

        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("Decimal128Array");
        assert_eq!(arr.len(), 5);
        assert_eq!(arr.value(0), 123);
        assert_eq!(arr.value(1), -123);
        assert_eq!(arr.value(2), 0);
        assert_eq!(arr.value(3), 456);
        assert!(arr.is_null(4));

        for lossy in [1231_i128, -1231_i128] {
            let err = rows_to_record_batch(
                Arc::clone(&schema),
                &cols,
                &[
                    vec![SybaseCellValue::Decimal(
                        SybaseDecimal::new(1230, 10, 3).unwrap(),
                    )],
                    vec![SybaseCellValue::Decimal(
                        SybaseDecimal::new(lossy, 10, 3).unwrap(),
                    )],
                ],
            )
            .expect_err("lossy decimal downscale must fail without partial output");
            assert_eq!(err.kind, SybaseErrorKind::Data);
        }

        let min_lossy = SybaseDecimal {
            mantissa: i128::MIN,
            precision: 38,
            scale: 3,
        };
        let min_err = rescale_decimal(&min_lossy, 2)
            .expect_err("i128::MIN with nonzero remainder must fail without panic");
        assert_eq!(min_err.kind, SybaseErrorKind::Data);

        let factor_overflow = SybaseDecimal {
            mantissa: 1,
            precision: 38,
            scale: 0,
        };
        let factor_err = rescale_decimal(&factor_overflow, 40)
            .expect_err("target scale factor overflow must fail");
        assert_eq!(factor_err.kind, SybaseErrorKind::Data);

        let mul_overflow = SybaseDecimal {
            mantissa: i128::MAX / 2,
            precision: 38,
            scale: 0,
        };
        let mul_err = rescale_decimal(&mul_overflow, 1)
            .expect_err("mantissa multiplication overflow must fail");
        assert_eq!(mul_err.kind, SybaseErrorKind::Data);
    }

    #[tokio::test]
    async fn sybase_arrow_stream_multi_batch_zero_row_and_exporter_parity() {
        use vertebra_db::ArrowStreamSourceExt;

        let cols = vec![
            col("id", SybaseTypeId::Int4, false),
            col("label", SybaseTypeId::VarChar, true),
        ];
        let rows: Vec<Vec<SybaseCellValue>> = (1..=5_i64)
            .map(|i| {
                vec![
                    SybaseCellValue::Int64(i),
                    if i == 2 {
                        SybaseCellValue::Null
                    } else {
                        SybaseCellValue::String(format!("v{i}"))
                    },
                ]
            })
            .collect();

        let mut stream =
            SybaseArrowStream::from_rows(&cols, rows, 2, None).expect("from_rows stream");
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(schema.field(1).name(), "label");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);

        let mut batches = Vec::new();
        while let Some(res) = stream.next_batch().await {
            let batch = res.expect("valid batch");
            assert_eq!(batch.schema(), schema);
            batches.push(batch);
        }
        assert!(stream.next_batch().await.is_none());
        let counts: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(counts, vec![2, 2, 1]);

        let mut empty_stream =
            SybaseArrowStream::from_rows(&cols, Vec::new(), 4, None).expect("empty stream");
        assert_eq!(empty_stream.schema(), schema);
        assert!(empty_stream.next_batch().await.is_none());
        assert!(empty_stream.next_batch().await.is_none());

        let mut exporter = SybaseArrowStreamExporter::new(&cols, 2, 0).expect("exporter");
        assert_eq!(exporter.schema(), schema);
        for i in 1..=3_i64 {
            exporter
                .push_row(vec![
                    SybaseCellValue::Int64(i),
                    SybaseCellValue::String(format!("e{i}")),
                ])
                .expect("push row");
        }
        let mut from_exp = exporter.into_arrow_stream(None).expect("into_arrow_stream");
        assert_eq!(from_exp.schema(), schema);
        let mut exp_counts = Vec::new();
        while let Some(res) = from_exp.next_batch().await {
            exp_counts.push(res.expect("batch").num_rows());
        }
        assert_eq!(exp_counts, vec![2, 1]);

        let zero_exp = SybaseArrowStreamExporter::new(&cols, 2, 0).expect("zero exporter");
        let mut zero_from_exp = zero_exp.into_arrow_stream(None).expect("zero stream");
        assert_eq!(zero_from_exp.schema(), schema);
        assert!(zero_from_exp.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn sybase_arrow_stream_cancel_handle_and_error_mapping() {
        use vertebra_db::ArrowStreamSourceExt;

        use crate::transport::SybaseCancelState;

        assert!(matches!(
            sybase_error_to_transport(SybaseError::cancelled("query cancelled")),
            TransportError::Cancelled
        ));
        assert!(matches!(
            sybase_error_to_transport(SybaseError::config("bad batch_size")),
            TransportError::InvalidConfig(_)
        ));
        assert!(matches!(
            sybase_error_to_transport(SybaseError::connection_failure("session closed")),
            TransportError::Closed
        ));
        assert!(matches!(
            sybase_error_to_transport(SybaseError::connection_failure("tcp reset")),
            TransportError::Io(_)
        ));
        assert!(matches!(
            sybase_error_to_transport(SybaseError::data("overflow")),
            TransportError::Io(_)
        ));

        let cols = vec![col("n", SybaseTypeId::Int4, false)];
        let bad_batch = SybaseArrowStream::from_rows(&cols, Vec::new(), 0, None);
        assert!(matches!(bad_batch, Err(TransportError::InvalidConfig(_))));

        let cancel_state = Arc::new(SybaseCancelState::new());
        let cancel_handle: Arc<dyn CancelHandle> =
            Arc::new(SybaseCancelHandle::new(Arc::clone(&cancel_state)));
        let (mut sender, mut stream) =
            SybaseArrowStream::channel(&cols, 2, 2, Some(cancel_handle)).expect("channel");

        let handle = stream.cancel_handle().expect("cancel handle");
        assert!(!cancel_state.take_armed());
        handle.cancel().await.expect("cancel signal");
        assert!(cancel_state.take_armed());

        assert!(
            sender
                .push_row(vec![SybaseCellValue::Int64(10)])
                .await
                .expect("push 1")
        );
        assert!(
            sender
                .push_row(vec![SybaseCellValue::Int64(20)])
                .await
                .expect("push 2")
        );
        sender
            .send_error(SybaseError::cancelled("Sybase query cancelled"))
            .await;

        let batch = stream
            .next_batch()
            .await
            .expect("first batch")
            .expect("ok batch");
        assert_eq!(batch.num_rows(), 2);
        let err = stream
            .next_batch()
            .await
            .expect("cancel error")
            .expect_err("must yield Cancelled");
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));
        assert!(stream.next_batch().await.is_none());
    }
}
