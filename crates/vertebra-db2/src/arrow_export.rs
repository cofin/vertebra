//! Streaming Arrow IPC `VTBARROW` POSIX shared-memory export for `vertebra-db2`.
//!
//! Feeds borrowed `justybase_db2::Db2ValueRef<'_>` cells directly into reusable columnar Arrow
//! [`ArrayBuilder`]s without per-row `Vec<Db2CellValue>` allocations, writing bounded
//! `RecordBatch` chunks into either a single [`ShmArrowStreamWriter`] region or a lazy
//! one-region-at-a-time stream.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::Datelike;
use tokio::sync::{mpsc, oneshot};
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::arrow_shm::{
    ArrowIpcDelivery, ThresholdArrowBatchWriter, write_batches_to_shm_unregistered,
};
use vertebra_db::runtime::db_runtime_handle;
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, ChannelArrowStreamSource, TransportError,
};

use crate::codecs::{
    Db2ColumnMeta, Db2Param, Db2SqlType, param_to_upstream, parse_db2_date, parse_db2_timestamp,
};
use crate::connection::marks_broken;
use crate::errors::{Db2Error, Db2ErrorKind};
use crate::runner::validate_and_plan;
use crate::streaming::{Db2OwnedConn, UpstreamRowStream};
use crate::transport::Db2CancelHandle;

/// POSIX shared-memory segment prefix for `vertebra-db2` Arrow IPC regions.
pub const DB2_SHM_PREFIX: &str = "/vtb-db2";

/// Default initial byte capacity (`64 KiB`) for a `VTBARROW` stream writer.
pub const DEFAULT_DB2_ARROW_SHM_CAPACITY: usize = 64 * 1024;

/// Tuple `(shm_name, payload_len, row_count, Arc<ShmRegion>)` returned by Arrow SHM writers.
pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>);

const UNIX_EPOCH_CE_DAYS: i32 = 719_163;
const MAX_INITIAL_BUILDER_CAPACITY: usize = 4_096;

/// Reusable columnar Arrow array builder for a single Db2 result column.
pub enum Db2ColumnBuilder {
    Boolean(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Decimal128 {
        builder: Decimal128Builder,
        precision: u8,
        scale: i8,
    },
    Binary(BinaryBuilder),
    Date32(Date32Builder),
    TimestampMicros(TimestampMicrosecondBuilder),
    Utf8(StringBuilder),
}

impl Db2ColumnBuilder {
    /// Append a SQL `NULL` value to this builder.
    pub fn append_null(&mut self) {
        match self {
            Self::Boolean(b) => b.append_null(),
            Self::Int16(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::Float32(b) => b.append_null(),
            Self::Float64(b) => b.append_null(),
            Self::Decimal128 { builder, .. } => builder.append_null(),
            Self::Binary(b) => b.append_null(),
            Self::Date32(b) => b.append_null(),
            Self::TimestampMicros(b) => b.append_null(),
            Self::Utf8(b) => b.append_null(),
        }
    }

    /// Finish the current array and reset the builder for subsequent chunks.
    pub fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::Int16(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float32(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Decimal128 {
                builder,
                precision,
                scale,
            } => {
                let arr = builder
                    .finish()
                    .with_data_type(DataType::Decimal128(*precision, *scale));
                Arc::new(arr)
            }
            Self::Binary(b) => Arc::new(b.finish()),
            Self::Date32(b) => Arc::new(b.finish()),
            Self::TimestampMicros(b) => Arc::new(b.finish()),
            Self::Utf8(b) => Arc::new(b.finish()),
        }
    }
}

/// Async source of borrowed Db2 result rows feeding directly into columnar Arrow builders.
pub trait Db2RowStream: Send {
    /// Result column metadata derived from DRDA SQLDA descriptors.
    fn columns(&self) -> &[Db2ColumnMeta];

    /// Pull the next row and append its values directly into `builders`, returning `Ok(true)` if
    /// a row was appended or `Ok(false)` at EOF.
    fn next_into_builders(
        &mut self,
        builders: &mut [Db2ColumnBuilder],
    ) -> impl Future<Output = Result<bool, Db2Error>> + Send;
}

/// Map a [`Db2SqlType`] to its canonical Arrow [`DataType`].
pub fn sql_type_to_arrow(sql_type: Db2SqlType) -> DataType {
    match sql_type {
        Db2SqlType::Boolean => DataType::Boolean,
        Db2SqlType::SmallInt => DataType::Int16,
        Db2SqlType::Integer => DataType::Int32,
        Db2SqlType::BigInt => DataType::Int64,
        Db2SqlType::Real => DataType::Float32,
        Db2SqlType::Double => DataType::Float64,
        Db2SqlType::Binary | Db2SqlType::VarBinary | Db2SqlType::Blob => DataType::Binary,
        Db2SqlType::Date => DataType::Date32,
        Db2SqlType::Timestamp { .. } => DataType::Timestamp(TimeUnit::Microsecond, None),
        Db2SqlType::Decimal { precision, scale }
            if (1..=38).contains(&precision) && scale <= precision =>
        {
            DataType::Decimal128(precision, scale as i8)
        }
        Db2SqlType::Decimal { .. }
        | Db2SqlType::DecFloat
        | Db2SqlType::Char
        | Db2SqlType::VarChar
        | Db2SqlType::Graphic
        | Db2SqlType::VarGraphic
        | Db2SqlType::Clob
        | Db2SqlType::DbClob
        | Db2SqlType::Time
        | Db2SqlType::Xml
        | Db2SqlType::Unknown(_) => DataType::Utf8,
    }
}

/// Build an Arrow [`Schema`] from DRDA column metadata.
pub fn build_arrow_schema(columns: &[Db2ColumnMeta]) -> Arc<Schema> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|col| Field::new(&col.name, sql_type_to_arrow(col.sql_type), col.nullable))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Allocate reusable columnar Arrow builders for `columns` sized for `capacity` rows.
pub fn new_column_builders(columns: &[Db2ColumnMeta], capacity: usize) -> Vec<Db2ColumnBuilder> {
    let cap = capacity.clamp(1, MAX_INITIAL_BUILDER_CAPACITY);
    columns
        .iter()
        .map(|col| match sql_type_to_arrow(col.sql_type) {
            DataType::Boolean => Db2ColumnBuilder::Boolean(BooleanBuilder::with_capacity(cap)),
            DataType::Int16 => Db2ColumnBuilder::Int16(Int16Builder::with_capacity(cap)),
            DataType::Int32 => Db2ColumnBuilder::Int32(Int32Builder::with_capacity(cap)),
            DataType::Int64 => Db2ColumnBuilder::Int64(Int64Builder::with_capacity(cap)),
            DataType::Float32 => Db2ColumnBuilder::Float32(Float32Builder::with_capacity(cap)),
            DataType::Float64 => Db2ColumnBuilder::Float64(Float64Builder::with_capacity(cap)),
            DataType::Decimal128(precision, scale) => {
                let builder = Decimal128Builder::with_capacity(cap)
                    .with_data_type(DataType::Decimal128(precision, scale));
                Db2ColumnBuilder::Decimal128 {
                    builder,
                    precision,
                    scale,
                }
            }
            DataType::Binary => {
                Db2ColumnBuilder::Binary(BinaryBuilder::with_capacity(cap, cap.saturating_mul(16)))
            }
            DataType::Date32 => Db2ColumnBuilder::Date32(Date32Builder::with_capacity(cap)),
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                Db2ColumnBuilder::TimestampMicros(TimestampMicrosecondBuilder::with_capacity(cap))
            }
            _ => Db2ColumnBuilder::Utf8(StringBuilder::with_capacity(cap, cap.saturating_mul(16))),
        })
        .collect()
}

/// Append a single borrowed upstream [`justybase_db2::Db2ValueRef`] directly into `builder`.
pub fn append_upstream_value(
    builder: &mut Db2ColumnBuilder,
    column: &Db2ColumnMeta,
    value: &justybase_db2::Db2ValueRef<'_>,
) -> Result<(), Db2Error> {
    match value {
        justybase_db2::Db2ValueRef::Lob(_)
        | justybase_db2::Db2ValueRef::ProgressiveLobReference { .. } => {
            return Err(Db2Error::not_supported(format!(
                "LOB column `{}` cannot be exported directly to Arrow; use stream_lob",
                column.name
            )));
        }
        justybase_db2::Db2ValueRef::Null => {
            builder.append_null();
            return Ok(());
        }
        _ => {}
    }

    match (builder, value) {
        (Db2ColumnBuilder::Boolean(b), justybase_db2::Db2ValueRef::Boolean(v)) => {
            b.append_value(*v);
        }
        (Db2ColumnBuilder::Boolean(b), justybase_db2::Db2ValueRef::Integer(v)) => {
            b.append_value(*v != 0);
        }
        (Db2ColumnBuilder::Int16(b), justybase_db2::Db2ValueRef::Integer(v)) => {
            let narrowed = i16::try_from(*v).map_err(|_| {
                Db2Error::data(format!(
                    "integer value {v} overflows SMALLINT in column `{}`",
                    column.name
                ))
            })?;
            b.append_value(narrowed);
        }
        (Db2ColumnBuilder::Int32(b), justybase_db2::Db2ValueRef::Integer(v)) => {
            let narrowed = i32::try_from(*v).map_err(|_| {
                Db2Error::data(format!(
                    "integer value {v} overflows INTEGER in column `{}`",
                    column.name
                ))
            })?;
            b.append_value(narrowed);
        }
        (Db2ColumnBuilder::Int64(b), justybase_db2::Db2ValueRef::Integer(v)) => {
            b.append_value(*v);
        }
        (Db2ColumnBuilder::Float32(b), justybase_db2::Db2ValueRef::Float(v)) => {
            b.append_value(*v as f32);
        }
        (Db2ColumnBuilder::Float32(b), justybase_db2::Db2ValueRef::Integer(v)) => {
            b.append_value(*v as f32);
        }
        (Db2ColumnBuilder::Float64(b), justybase_db2::Db2ValueRef::Float(v)) => {
            b.append_value(*v);
        }
        (Db2ColumnBuilder::Float64(b), justybase_db2::Db2ValueRef::Integer(v)) => {
            b.append_value(*v as f64);
        }
        (
            Db2ColumnBuilder::Decimal128 {
                builder,
                precision,
                scale,
            },
            justybase_db2::Db2ValueRef::Decimal(s) | justybase_db2::Db2ValueRef::Text(s),
        ) => {
            let mantissa = parse_decimal128_str(s, *precision, *scale, &column.name)?;
            builder.append_value(mantissa);
        }
        (
            Db2ColumnBuilder::Decimal128 {
                builder,
                precision,
                scale,
            },
            justybase_db2::Db2ValueRef::Integer(v),
        ) => {
            let mantissa = scale_int_to_decimal128(*v, *precision, *scale, &column.name)?;
            builder.append_value(mantissa);
        }
        (Db2ColumnBuilder::Binary(b), justybase_db2::Db2ValueRef::Bytes(bytes)) => {
            b.append_value(bytes);
        }
        (Db2ColumnBuilder::Binary(b), justybase_db2::Db2ValueRef::Text(text)) => {
            b.append_value(text.as_bytes());
        }
        (Db2ColumnBuilder::Date32(b), justybase_db2::Db2ValueRef::Text(text)) => {
            let date = parse_db2_date(text, &column.name)?;
            b.append_value(date.num_days_from_ce() - UNIX_EPOCH_CE_DAYS);
        }
        (Db2ColumnBuilder::TimestampMicros(b), justybase_db2::Db2ValueRef::Text(text)) => {
            let dt = parse_db2_timestamp(text, &column.name)?;
            b.append_value(dt.and_utc().timestamp_micros());
        }
        (
            Db2ColumnBuilder::Utf8(b),
            justybase_db2::Db2ValueRef::Text(s) | justybase_db2::Db2ValueRef::Decimal(s),
        ) => {
            b.append_value(s);
        }
        (Db2ColumnBuilder::Utf8(b), justybase_db2::Db2ValueRef::Boolean(v)) => {
            b.append_value(if *v { "true" } else { "false" });
        }
        (Db2ColumnBuilder::Utf8(b), justybase_db2::Db2ValueRef::Integer(v)) => {
            b.append_value(v.to_string());
        }
        (Db2ColumnBuilder::Utf8(b), justybase_db2::Db2ValueRef::Float(v)) => {
            b.append_value(v.to_string());
        }
        (Db2ColumnBuilder::Utf8(b), justybase_db2::Db2ValueRef::Bytes(bytes)) => {
            b.append_value(String::from_utf8_lossy(bytes));
        }
        _ => {
            return Err(Db2Error::data(format!(
                "incompatible Db2 value for Arrow column `{}` ({:?})",
                column.name, column.sql_type
            )));
        }
    }

    Ok(())
}

fn parse_decimal128_str(
    raw: &str,
    precision: u8,
    scale: i8,
    col_name: &str,
) -> Result<i128, Db2Error> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Db2Error::data(format!(
            "empty decimal value in column `{col_name}`"
        )));
    }
    let (negative, rest) = match trimmed.as_bytes()[0] {
        b'-' => (true, &trimmed[1..]),
        b'+' => (false, &trimmed[1..]),
        _ => (false, trimmed),
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((int_p, frac_p)) => {
            if frac_p.contains('.') {
                return Err(Db2Error::data(format!(
                    "malformed decimal `{raw}` in column `{col_name}`"
                )));
            }
            (int_p, frac_p)
        }
        None => (rest, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(Db2Error::data(format!(
            "malformed decimal `{raw}` in column `{col_name}`"
        )));
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(Db2Error::data(format!(
            "malformed decimal `{raw}` in column `{col_name}`"
        )));
    }
    let scale_usize = usize::try_from(scale).map_err(|_| {
        Db2Error::data(format!(
            "unsupported negative scale {scale} in column `{col_name}`"
        ))
    })?;
    let (kept_frac, pad_zeros) = if frac_part.len() > scale_usize {
        if frac_part.as_bytes()[scale_usize..]
            .iter()
            .any(|&b| b != b'0')
        {
            return Err(Db2Error::data(format!(
                "lossy decimal `{raw}` exceeds scale {scale} in column `{col_name}`"
            )));
        }
        (&frac_part.as_bytes()[..scale_usize], 0)
    } else {
        (frac_part.as_bytes(), scale_usize - frac_part.len())
    };

    let mut acc: i128 = 0;
    for &b in int_part.as_bytes().iter().chain(kept_frac.iter()) {
        let digit = i128::from(b - b'0');
        acc = acc.checked_mul(10).ok_or_else(|| {
            Db2Error::data(format!(
                "decimal `{raw}` overflows i128 in column `{col_name}`"
            ))
        })?;
        acc = if negative {
            acc.checked_sub(digit)
        } else {
            acc.checked_add(digit)
        }
        .ok_or_else(|| {
            Db2Error::data(format!(
                "decimal `{raw}` overflows i128 in column `{col_name}`"
            ))
        })?;
    }
    for _ in 0..pad_zeros {
        acc = acc.checked_mul(10).ok_or_else(|| {
            Db2Error::data(format!(
                "decimal `{raw}` overflows i128 in column `{col_name}`"
            ))
        })?;
    }

    let limit = 10_i128.pow(u32::from(precision));
    if acc <= -limit || acc >= limit {
        return Err(Db2Error::data(format!(
            "decimal `{raw}` overflows DECIMAL({precision}, {scale}) in column `{col_name}`"
        )));
    }
    Ok(acc)
}

fn scale_int_to_decimal128(
    val: i64,
    precision: u8,
    scale: i8,
    col_name: &str,
) -> Result<i128, Db2Error> {
    let scale_u32 = u32::try_from(scale).map_err(|_| {
        Db2Error::data(format!(
            "unsupported negative scale {scale} in column `{col_name}`"
        ))
    })?;
    let factor = 10_i128.checked_pow(scale_u32).ok_or_else(|| {
        Db2Error::data(format!(
            "decimal scale {scale} overflow in column `{col_name}`"
        ))
    })?;
    let scaled = i128::from(val).checked_mul(factor).ok_or_else(|| {
        Db2Error::data(format!(
            "integer `{val}` overflows DECIMAL({precision}, {scale}) in column `{col_name}`"
        ))
    })?;
    let limit = 10_i128.pow(u32::from(precision));
    if scaled <= -limit || scaled >= limit {
        return Err(Db2Error::data(format!(
            "integer `{val}` overflows DECIMAL({precision}, {scale}) in column `{col_name}`"
        )));
    }
    Ok(scaled)
}

/// Finish `builders` into a [`RecordBatch`] matching `schema`, resetting each builder for reuse.
pub fn finish_record_batch(
    schema: &Arc<Schema>,
    builders: &mut [Db2ColumnBuilder],
) -> Result<RecordBatch, Db2Error> {
    if builders.len() != schema.fields().len() {
        return Err(Db2Error::data(format!(
            "Arrow builder count {} does not match schema field count {}",
            builders.len(),
            schema.fields().len()
        )));
    }
    if schema.fields().is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    let mut arrays = Vec::with_capacity(builders.len());
    for builder in builders.iter_mut() {
        arrays.push(builder.finish());
    }
    RecordBatch::try_new(Arc::clone(schema), arrays)
        .map_err(|err| Db2Error::data(format!("failed to construct Arrow RecordBatch: {err}")))
}

fn reset_builders(builders: &mut [Db2ColumnBuilder]) {
    for builder in builders.iter_mut() {
        let _ = builder.finish();
    }
}

/// Stream every row from `stream` in bounded `chunk_rows` `RecordBatch` chunks into a single
/// Arrow IPC stream.
///
/// Results with fewer than `threshold_rows` rows are delivered inline while they stay below
/// [`MAX_INLINE_ARROW_IPC_BYTES`](vertebra_db::arrow_shm::MAX_INLINE_ARROW_IPC_BYTES).
/// Larger results use an unregistered `VTBARROW` POSIX shared-memory region.
pub async fn stream_to_arrow<S: Db2RowStream>(
    stream: &mut S,
    chunk_rows: usize,
    threshold_rows: usize,
) -> Result<ArrowIpcDelivery, Db2Error> {
    let eff_chunk = chunk_rows.max(1);
    let schema = build_arrow_schema(stream.columns());
    let mut builders = new_column_builders(stream.columns(), eff_chunk);
    let shm_name = next_shm_name(DB2_SHM_PREFIX, '-');
    let mut writer = ThresholdArrowBatchWriter::create(
        &shm_name,
        DEFAULT_DB2_ARROW_SHM_CAPACITY,
        &schema,
        threshold_rows,
    )
    .map_err(Db2Error::internal)?;

    loop {
        let mut rows_in_chunk = 0usize;
        let mut eof = false;
        while rows_in_chunk < eff_chunk {
            if stream.next_into_builders(&mut builders).await? {
                rows_in_chunk += 1;
            } else {
                eof = true;
                break;
            }
        }

        if rows_in_chunk > 0 {
            let batch = finish_record_batch(&schema, &mut builders)?;
            writer.write(&batch).map_err(Db2Error::internal)?;
        }

        if eof {
            break;
        }
    }

    writer.finish().map_err(Db2Error::internal)
}

/// Pull at most `chunk_rows` rows from `stream` into reusable `builders` and write a single
/// unregistered `VTBARROW` shared-memory region.
///
/// Emits a zero-row schema-only stream when EOF is reached before any batch has been yielded,
/// and returns `Ok(None)` once all batches have been yielded.
pub async fn next_shm_batch<S: Db2RowStream>(
    stream: &mut S,
    schema: &Arc<Schema>,
    builders: &mut [Db2ColumnBuilder],
    chunk_rows: usize,
    emitted_any: &mut bool,
) -> Result<Option<ShmArrowBatchPart>, Db2Error> {
    if builders.len() != stream.columns().len() || builders.len() != schema.fields().len() {
        return Err(Db2Error::data(format!(
            "Arrow builder count {} does not match stream width {} / schema width {}",
            builders.len(),
            stream.columns().len(),
            schema.fields().len()
        )));
    }
    let eff_chunk = chunk_rows.max(1);
    let mut rows_in_chunk = 0usize;

    while rows_in_chunk < eff_chunk {
        match stream.next_into_builders(builders).await {
            Ok(true) => rows_in_chunk += 1,
            Ok(false) => break,
            Err(err) => {
                reset_builders(builders);
                return Err(err);
            }
        }
    }

    let batch_storage;
    let batches: &[RecordBatch] = if rows_in_chunk == 0 {
        if *emitted_any {
            return Ok(None);
        }
        *emitted_any = true;
        &[]
    } else {
        *emitted_any = true;
        batch_storage = finish_record_batch(schema, builders)?;
        std::slice::from_ref(&batch_storage)
    };
    let shm_name = next_shm_name(DB2_SHM_PREFIX, '-');

    write_batches_to_shm_unregistered(&shm_name, schema, batches)
        .map(Some)
        .map_err(Db2Error::internal)
}

const DEFAULT_DB2_ARROW_CHANNEL_CAPACITY: usize = 2;

/// Map a [`Db2Error`] into an engine-neutral [`TransportError`].
#[must_use]
pub fn db2_error_to_transport(err: Db2Error) -> TransportError {
    match err.kind {
        Db2ErrorKind::QueryCancelled => TransportError::Cancelled,
        Db2ErrorKind::ConnectionFailure => {
            if err.message.to_ascii_lowercase().contains("closed") {
                TransportError::Closed
            } else {
                TransportError::Io(io::Error::new(io::ErrorKind::ConnectionReset, err.message))
            }
        }
        Db2ErrorKind::Interface => TransportError::InvalidConfig(err.message),
        _ => TransportError::Io(io::Error::other(err.message)),
    }
}

impl CancelHandle for Db2CancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move { self.interrupt().await.map_err(db2_error_to_transport) })
    }
}

/// Pull at most `chunk_rows` rows from `stream` into reusable `builders` and construct one Arrow
/// [`RecordBatch`], returning `Ok(None)` at EOF without emitting empty batches.
pub async fn next_record_batch<S: Db2RowStream>(
    stream: &mut S,
    schema: &SchemaRef,
    builders: &mut [Db2ColumnBuilder],
    chunk_rows: usize,
) -> Result<Option<RecordBatch>, Db2Error> {
    if builders.len() != stream.columns().len() || builders.len() != schema.fields().len() {
        return Err(Db2Error::data(format!(
            "Arrow builder count {} does not match stream width {} / schema width {}",
            builders.len(),
            stream.columns().len(),
            schema.fields().len()
        )));
    }
    let eff_chunk = chunk_rows.max(1);
    let mut rows_in_chunk = 0usize;

    while rows_in_chunk < eff_chunk {
        match stream.next_into_builders(builders).await {
            Ok(true) => rows_in_chunk += 1,
            Ok(false) => break,
            Err(err) => {
                reset_builders(builders);
                return Err(err);
            }
        }
    }

    if rows_in_chunk == 0 {
        return Ok(None);
    }
    finish_record_batch(schema, builders).map(Some)
}

fn spawn_db2_task<F>(fut: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            handle.spawn(fut);
        }
        Err(_) => {
            db_runtime_handle().spawn(fut);
        }
    }
}

/// Pure-Rust [`ArrowStreamSource`] streaming bounded Arrow [`RecordBatch`] chunks from an IBM Db2
/// row stream or live DRDA query, paired with an optional [`CancelHandle`].
pub struct Db2ArrowStream {
    inner: ChannelArrowStreamSource,
}

impl Db2ArrowStream {
    /// Wrap a bounded `RecordBatch` channel paired with an optional [`CancelHandle`].
    #[must_use]
    pub fn from_channel(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        Self {
            inner: ChannelArrowStreamSource::new(schema, rx, cancel),
        }
    }

    /// Stream bounded `chunk_rows` [`RecordBatch`]es from any [`Db2RowStream`] over a bounded
    /// channel paired with an optional [`CancelHandle`].
    #[must_use]
    pub fn from_row_stream<S: Db2RowStream + 'static>(
        stream: S,
        chunk_rows: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        Self::from_row_stream_with_capacity(
            stream,
            chunk_rows,
            DEFAULT_DB2_ARROW_CHANNEL_CAPACITY,
            cancel,
        )
    }

    /// Stream bounded `chunk_rows` [`RecordBatch`]es from any [`Db2RowStream`] using an explicit
    /// channel buffer capacity (`>= 1`).
    #[must_use]
    pub fn from_row_stream_with_capacity<S: Db2RowStream + 'static>(
        mut stream: S,
        chunk_rows: usize,
        channel_capacity: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let schema = build_arrow_schema(stream.columns());
        let eff_chunk = chunk_rows.max(1);
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));
        let producer_schema = Arc::clone(&schema);

        spawn_db2_task(async move {
            let mut builders = new_column_builders(stream.columns(), eff_chunk);
            loop {
                match next_record_batch(&mut stream, &producer_schema, &mut builders, eff_chunk)
                    .await
                {
                    Ok(Some(batch)) => {
                        if tx.send(Ok(batch)).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        let _ = tx.send(Err(db2_error_to_transport(err))).await;
                        break;
                    }
                }
            }
        });

        Self::from_channel(schema, rx, cancel)
    }

    /// Execute a live DRDA query on `conn` and stream bounded `chunk_rows` [`RecordBatch`]es
    /// paired with the connection's [`Db2CancelHandle`].
    pub async fn open(
        mut conn: Db2OwnedConn,
        sql: String,
        params: Vec<Db2Param>,
        chunk_rows: usize,
    ) -> Result<Self, TransportError> {
        validate_and_plan(&mut conn, &sql, &params).map_err(db2_error_to_transport)?;

        let cancel: Arc<dyn CancelHandle> = Arc::new(conn.cancel.clone());
        let (schema_tx, schema_rx) = oneshot::channel::<Result<SchemaRef, TransportError>>();
        let (tx, rx) = mpsc::channel(DEFAULT_DB2_ARROW_CHANNEL_CAPACITY);
        let values: Vec<justybase_db2::Db2Value> = params.iter().map(param_to_upstream).collect();
        let lowercase_columns = conn.config.enable_lowercase_column_names;
        let eff_chunk = chunk_rows.max(1);

        spawn_db2_task(async move {
            let mut schema_tx = Some(schema_tx);
            let mut dropped_early = false;
            let mut stream_err: Option<Db2Error> = None;
            let mut close_err: Option<justybase_db2::Db2Error> = None;
            let mut open_err: Option<justybase_db2::Db2Error> = None;

            {
                let open_res = if values.is_empty() {
                    conn.upstream_mut().query_stream(&sql).await
                } else {
                    conn.upstream_mut()
                        .query_stream_with_params(&sql, &values)
                        .await
                };
                match open_res {
                    Err(err) => {
                        open_err = Some(err);
                    }
                    Ok(mut reader) => {
                        match UpstreamRowStream::open_with_casing(&mut reader, lowercase_columns)
                            .await
                        {
                            Err(err) => {
                                stream_err = Some(err);
                            }
                            Ok(mut stream) => {
                                let schema = build_arrow_schema(stream.columns());
                                let sent = schema_tx
                                    .take()
                                    .is_some_and(|stx| stx.send(Ok(Arc::clone(&schema))).is_ok());
                                if !sent {
                                    dropped_early = true;
                                } else {
                                    let mut builders =
                                        new_column_builders(stream.columns(), eff_chunk);
                                    loop {
                                        match next_record_batch(
                                            &mut stream,
                                            &schema,
                                            &mut builders,
                                            eff_chunk,
                                        )
                                        .await
                                        {
                                            Ok(Some(batch)) => {
                                                if tx.send(Ok(batch)).await.is_err() {
                                                    dropped_early = true;
                                                    break;
                                                }
                                            }
                                            Ok(None) => break,
                                            Err(err) => {
                                                stream_err = Some(err);
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        if let Err(err) = reader.close().await {
                            close_err = Some(err);
                        }
                    }
                }
            }

            conn.sync_broken_from_upstream();
            if dropped_early {
                conn.mark_broken();
                drop(conn);
                return;
            }
            if let Some(err) = open_err {
                let mapped = db2_error_to_transport(conn.record_upstream_error(err));
                if let Some(stx) = schema_tx.take() {
                    let _ = stx.send(Err(mapped));
                } else {
                    let _ = tx.send(Err(mapped)).await;
                }
            } else if let Some(err) = stream_err {
                if marks_broken(&err) || close_err.is_some() {
                    conn.mark_broken();
                }
                let mapped = db2_error_to_transport(err);
                if let Some(stx) = schema_tx.take() {
                    let _ = stx.send(Err(mapped));
                } else {
                    let _ = tx.send(Err(mapped)).await;
                }
            } else if let Some(err) = close_err {
                let mapped = db2_error_to_transport(conn.record_upstream_error(err));
                let _ = tx.send(Err(mapped)).await;
            }

            if conn.broken {
                drop(conn);
            } else {
                conn.release_or_close().await;
            }
        });

        let schema = schema_rx.await.map_err(|_| TransportError::Closed)??;
        Ok(Self::from_channel(schema, rx, Some(cancel)))
    }
}

impl ArrowStreamSource for Db2ArrowStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        Pin::new(&mut self.inner).poll_next_batch(cx)
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.inner.cancel_handle()
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_ipc::reader::StreamReader;
    use vertebra_db::arrow_shm::ShmArrowFrameHeader;

    use super::*;
    use crate::errors::Db2ErrorKind;

    fn make_col(name: &str, sql_type: Db2SqlType) -> Db2ColumnMeta {
        Db2ColumnMeta {
            name: name.to_string(),
            sql_type,
            nullable: true,
            display_size: None,
            precision: None,
            scale: None,
        }
    }

    struct InMemoryRowStream {
        columns: Vec<Db2ColumnMeta>,
        rows: Vec<Vec<justybase_db2::Db2Value>>,
        index: usize,
        fail_at: Option<usize>,
    }

    impl Db2RowStream for InMemoryRowStream {
        fn columns(&self) -> &[Db2ColumnMeta] {
            &self.columns
        }

        async fn next_into_builders(
            &mut self,
            builders: &mut [Db2ColumnBuilder],
        ) -> Result<bool, Db2Error> {
            if self.fail_at == Some(self.index) {
                return Err(Db2Error::connection_failure("simulated mid-stream failure"));
            }
            let Some(row) = self.rows.get(self.index) else {
                return Ok(false);
            };
            if row.len() != self.columns.len() || builders.len() != self.columns.len() {
                return Err(Db2Error::data(format!(
                    "row width {} does not match column count {}",
                    row.len(),
                    self.columns.len()
                )));
            }
            for ((builder, col), val) in
                builders.iter_mut().zip(self.columns.iter()).zip(row.iter())
            {
                let vref = justybase_db2::Db2ValueRef::from(val);
                append_upstream_value(builder, col, &vref)?;
            }
            self.index += 1;
            Ok(true)
        }
    }

    fn expect_shm_part(delivery: ArrowIpcDelivery) -> ShmArrowBatchPart {
        match delivery {
            ArrowIpcDelivery::Shm {
                shm_name,
                byte_len,
                row_count,
                region,
            } => (shm_name, byte_len, row_count, region),
            ArrowIpcDelivery::Inline { row_count, .. } => {
                panic!("expected shared memory, got {row_count} inline row(s)")
            }
        }
    }

    fn decode_shm_part(part: &ShmArrowBatchPart) -> (Arc<Schema>, Vec<RecordBatch>) {
        let (_, byte_len, _, region) = part;
        // SAFETY: Test owns the finished immutable `ShmRegion` for the duration of this borrow.
        let slice = unsafe { region.as_slice() };
        let header = ShmArrowFrameHeader::from_slice(slice).expect("valid VTBARROW header");
        assert_eq!(header.byte_len as usize, *byte_len);
        let payload = &slice[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + *byte_len];
        let reader = StreamReader::try_new(Cursor::new(payload), None).expect("open StreamReader");
        let schema = reader.schema();
        let batches: Vec<RecordBatch> = reader.map(|r| r.expect("valid batch")).collect();
        (schema, batches)
    }

    #[test]
    fn test_sql_type_to_arrow_matrix() {
        assert_eq!(sql_type_to_arrow(Db2SqlType::Boolean), DataType::Boolean);
        assert_eq!(sql_type_to_arrow(Db2SqlType::SmallInt), DataType::Int16);
        assert_eq!(sql_type_to_arrow(Db2SqlType::Integer), DataType::Int32);
        assert_eq!(sql_type_to_arrow(Db2SqlType::BigInt), DataType::Int64);
        assert_eq!(sql_type_to_arrow(Db2SqlType::Real), DataType::Float32);
        assert_eq!(sql_type_to_arrow(Db2SqlType::Double), DataType::Float64);
        assert_eq!(sql_type_to_arrow(Db2SqlType::Binary), DataType::Binary);
        assert_eq!(sql_type_to_arrow(Db2SqlType::VarBinary), DataType::Binary);
        assert_eq!(sql_type_to_arrow(Db2SqlType::Blob), DataType::Binary);
        assert_eq!(sql_type_to_arrow(Db2SqlType::Date), DataType::Date32);
        assert_eq!(
            sql_type_to_arrow(Db2SqlType::Timestamp { scale: 6 }),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            sql_type_to_arrow(Db2SqlType::Decimal {
                precision: 18,
                scale: 4
            }),
            DataType::Decimal128(18, 4)
        );
        assert_eq!(
            sql_type_to_arrow(Db2SqlType::Decimal {
                precision: 0,
                scale: 0
            }),
            DataType::Utf8
        );
        assert_eq!(
            sql_type_to_arrow(Db2SqlType::Decimal {
                precision: 39,
                scale: 2
            }),
            DataType::Utf8
        );
        assert_eq!(
            sql_type_to_arrow(Db2SqlType::Decimal {
                precision: 5,
                scale: 6
            }),
            DataType::Utf8
        );
        assert_eq!(sql_type_to_arrow(Db2SqlType::DecFloat), DataType::Utf8);
        assert_eq!(sql_type_to_arrow(Db2SqlType::VarChar), DataType::Utf8);
        assert_eq!(sql_type_to_arrow(Db2SqlType::Time), DataType::Utf8);
    }

    #[tokio::test]
    async fn test_zero_row_stream_preserves_explicit_schema() {
        let mut stream = InMemoryRowStream {
            columns: vec![
                make_col("id", Db2SqlType::Integer),
                make_col("name", Db2SqlType::VarChar),
                make_col("created", Db2SqlType::Timestamp { scale: 6 }),
            ],
            rows: Vec::new(),
            index: 0,
            fail_at: None,
        };

        let delivery = stream_to_arrow(&mut stream, 128, 0)
            .await
            .expect("zero row export");
        let part = expect_shm_part(delivery);
        assert_eq!(part.2, 0);
        let (schema, batches) = decode_shm_part(&part);
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert!(batches.is_empty());
    }

    #[tokio::test]
    async fn test_stream_exceeding_32_mib_writes_single_shm_region() {
        let payload_chunk = "x".repeat(64 * 1024);
        let row_count = 576; // 576 * 64 KiB = 36 MiB
        let rows: Vec<Vec<justybase_db2::Db2Value>> = (0..row_count)
            .map(|_| vec![justybase_db2::Db2Value::Text(payload_chunk.clone())])
            .collect();
        let mut stream = InMemoryRowStream {
            columns: vec![make_col("body", Db2SqlType::VarChar)],
            rows,
            index: 0,
            fail_at: None,
        };

        let delivery = stream_to_arrow(&mut stream, 32, 0)
            .await
            .expect("36 MiB export");
        let part = expect_shm_part(delivery);
        assert!(part.1 > 32 * 1024 * 1024, "expected > 32 MiB IPC payload");
        assert_eq!(part.2, row_count);
        let (_schema, batches) = decode_shm_part(&part);
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, row_count);
    }

    #[tokio::test]
    async fn test_next_shm_batch_lazy_chunking() {
        let rows: Vec<Vec<justybase_db2::Db2Value>> = (0..10)
            .map(|i| vec![justybase_db2::Db2Value::Integer(i)])
            .collect();
        let mut stream = InMemoryRowStream {
            columns: vec![make_col("n", Db2SqlType::BigInt)],
            rows,
            index: 0,
            fail_at: None,
        };
        let schema = build_arrow_schema(stream.columns());
        let mut builders = new_column_builders(stream.columns(), 4);
        let mut emitted_any = false;
        let mut counts = Vec::new();

        while let Some(part) =
            next_shm_batch(&mut stream, &schema, &mut builders, 4, &mut emitted_any)
                .await
                .expect("next batch")
        {
            let (_s, batches) = decode_shm_part(&part);
            let rows_decoded: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows_decoded, part.2);
            counts.push(part.2);
            drop(part);
        }

        assert_eq!(counts, vec![4, 4, 2]);
        assert!(
            next_shm_batch(&mut stream, &schema, &mut builders, 4, &mut emitted_any)
                .await
                .expect("post-eof")
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_mid_stream_error_unlinks_segment() {
        let mut stream = InMemoryRowStream {
            columns: vec![make_col("n", Db2SqlType::Integer)],
            rows: vec![
                vec![justybase_db2::Db2Value::Integer(1)],
                vec![justybase_db2::Db2Value::Integer(2)],
                vec![justybase_db2::Db2Value::Integer(3)],
            ],
            index: 0,
            fail_at: Some(2),
        };

        let err = stream_to_arrow(&mut stream, 1, 0)
            .await
            .expect_err("mid-stream failure");
        assert_eq!(err.kind, Db2ErrorKind::ConnectionFailure);
        assert!(
            vertebra_db::arrow_shm::ACTIVE_ARROW_SHM_REGIONS
                .iter()
                .all(|entry| !entry.key().starts_with(DB2_SHM_PREFIX)),
            "failed export must not leave registered segments"
        );
    }

    #[tokio::test]
    async fn stream_to_arrow_delivers_inline_only_below_threshold_rows() {
        for (threshold_rows, inline) in [(0, false), (4, false), (5, false), (6, true)] {
            let mut stream = InMemoryRowStream {
                columns: vec![make_col("id", Db2SqlType::Integer)],
                rows: (0..5)
                    .map(|n| vec![justybase_db2::Db2Value::Integer(n)])
                    .collect(),
                index: 0,
                fail_at: None,
            };
            let delivery = stream_to_arrow(&mut stream, 2, threshold_rows)
                .await
                .expect("export");
            let counts: Vec<usize> = match delivery {
                ArrowIpcDelivery::Inline {
                    ipc_bytes,
                    row_count,
                    columns,
                } => {
                    assert!(inline, "threshold_rows={threshold_rows} must use SHM");
                    assert_eq!(row_count, 5);
                    assert_eq!(columns, ["id"]);
                    StreamReader::try_new(Cursor::new(ipc_bytes), None)
                        .expect("open StreamReader")
                        .map(|r| r.expect("valid batch").num_rows())
                        .collect()
                }
                shm => {
                    assert!(!inline, "threshold_rows={threshold_rows} must stay inline");
                    let part = expect_shm_part(shm);
                    assert_eq!(part.2, 5);
                    let (_schema, batches) = decode_shm_part(&part);
                    batches.iter().map(RecordBatch::num_rows).collect()
                }
            };
            assert_eq!(counts, [2, 2, 1]);
        }
    }

    #[tokio::test]
    async fn test_row_width_mismatch_returns_data_error() {
        let mut stream = InMemoryRowStream {
            columns: vec![
                make_col("a", Db2SqlType::Integer),
                make_col("b", Db2SqlType::Integer),
            ],
            rows: vec![vec![justybase_db2::Db2Value::Integer(1)]],
            index: 0,
            fail_at: None,
        };
        let err = stream_to_arrow(&mut stream, 4, 0)
            .await
            .expect_err("width mismatch");
        assert_eq!(err.kind, Db2ErrorKind::Data);
    }

    #[test]
    fn test_int64_narrowing_overflow_returns_data_error() {
        let small_col = make_col("s", Db2SqlType::SmallInt);
        let mut small_builder = Db2ColumnBuilder::Int16(Int16Builder::with_capacity(2));
        let err16 = append_upstream_value(
            &mut small_builder,
            &small_col,
            &justybase_db2::Db2ValueRef::Integer(i64::from(i16::MAX) + 1),
        )
        .expect_err("i16 overflow");
        assert_eq!(err16.kind, Db2ErrorKind::Data);

        let int_col = make_col("i", Db2SqlType::Integer);
        let mut int_builder = Db2ColumnBuilder::Int32(Int32Builder::with_capacity(2));
        let err32 = append_upstream_value(
            &mut int_builder,
            &int_col,
            &justybase_db2::Db2ValueRef::Integer(i64::from(i32::MAX) + 1),
        )
        .expect_err("i32 overflow");
        assert_eq!(err32.kind, Db2ErrorKind::Data);
    }

    #[tokio::test]
    async fn test_decimal128_two_shm_batches_and_decfloat_text() {
        use arrow_array::{Array, Decimal128Array, StringArray};

        let cols = vec![
            make_col(
                "amt",
                Db2SqlType::Decimal {
                    precision: 31,
                    scale: 4,
                },
            ),
            make_col("flt", Db2SqlType::DecFloat),
        ];
        let rows = vec![
            vec![
                justybase_db2::Db2Value::Decimal("-12.3400".to_string()),
                justybase_db2::Db2Value::Decimal("1.23E+5".to_string()),
            ],
            vec![
                justybase_db2::Db2Value::Decimal("0".to_string()),
                justybase_db2::Db2Value::Decimal("-0.0".to_string()),
            ],
            vec![justybase_db2::Db2Value::Null, justybase_db2::Db2Value::Null],
            vec![
                justybase_db2::Db2Value::Decimal("123456789012345678901234567.8901".to_string()),
                justybase_db2::Db2Value::Decimal("Infinity".to_string()),
            ],
        ];
        let mut stream = InMemoryRowStream {
            columns: cols,
            rows,
            index: 0,
            fail_at: None,
        };
        let schema = build_arrow_schema(stream.columns());
        let mut builders = new_column_builders(stream.columns(), 2);
        let mut emitted_any = false;

        let part1 = next_shm_batch(&mut stream, &schema, &mut builders, 2, &mut emitted_any)
            .await
            .expect("batch 1")
            .expect("some batch 1");
        let (s1, b1) = decode_shm_part(&part1);
        assert_eq!(s1.field(0).data_type(), &DataType::Decimal128(31, 4));
        assert_eq!(s1.field(1).data_type(), &DataType::Utf8);
        let dec1 = b1[0]
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("Decimal128Array");
        assert_eq!(dec1.value(0), -123_400);
        assert_eq!(dec1.value(1), 0);
        let flt1 = b1[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(flt1.value(0), "1.23E+5");
        assert_eq!(flt1.value(1), "-0.0");

        let part2 = next_shm_batch(&mut stream, &schema, &mut builders, 2, &mut emitted_any)
            .await
            .expect("batch 2")
            .expect("some batch 2");
        let (s2, b2) = decode_shm_part(&part2);
        assert_eq!(s2.field(0).data_type(), &DataType::Decimal128(31, 4));
        assert_eq!(s2.field(1).data_type(), &DataType::Utf8);
        let dec2 = b2[0]
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("Decimal128Array");
        assert!(dec2.is_null(0));
        assert_eq!(
            dec2.value(1),
            1_234_567_890_123_456_789_012_345_678_901_i128
        );
        let flt2 = b2[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert!(flt2.is_null(0));
        assert_eq!(flt2.value(1), "Infinity");
    }

    #[test]
    fn test_decimal128_rejects_excess_precision_inexact_scale_and_malformed() {
        let col = make_col(
            "d",
            Db2SqlType::Decimal {
                precision: 5,
                scale: 2,
            },
        );
        let mut builders = new_column_builders(std::slice::from_ref(&col), 4);
        for bad in [
            "1000.00", "-1000.00", "1.234", "-1.234", "abc", "", "1.2.3", ".",
        ] {
            let err = append_upstream_value(
                &mut builders[0],
                &col,
                &justybase_db2::Db2ValueRef::Decimal(bad),
            )
            .expect_err(&format!("expected failure for {bad:?}"));
            assert_eq!(err.kind, Db2ErrorKind::Data);
        }
        append_upstream_value(
            &mut builders[0],
            &col,
            &justybase_db2::Db2ValueRef::Decimal("+999.9900"),
        )
        .expect("trailing zero beyond scale must succeed");
    }

    #[test]
    fn test_decimal128_two_record_batches_retain_precision_scale_and_decfloat() {
        use arrow_array::{Array, Decimal128Array, StringArray};

        let cols = vec![
            make_col(
                "amt",
                Db2SqlType::Decimal {
                    precision: 31,
                    scale: 4,
                },
            ),
            make_col("flt", Db2SqlType::DecFloat),
        ];
        let schema = build_arrow_schema(&cols);
        let mut builders = new_column_builders(&cols, 2);

        append_upstream_value(
            &mut builders[0],
            &cols[0],
            &justybase_db2::Db2ValueRef::Decimal("-12.3400"),
        )
        .expect("neg fraction");
        append_upstream_value(
            &mut builders[1],
            &cols[1],
            &justybase_db2::Db2ValueRef::Decimal("1.23E+5"),
        )
        .expect("decfloat sci");
        append_upstream_value(
            &mut builders[0],
            &cols[0],
            &justybase_db2::Db2ValueRef::Decimal("0"),
        )
        .expect("zero");
        append_upstream_value(
            &mut builders[1],
            &cols[1],
            &justybase_db2::Db2ValueRef::Decimal("-0.0"),
        )
        .expect("neg zero");

        let batch1 = finish_record_batch(&schema, &mut builders).expect("batch 1");
        assert_eq!(
            batch1.schema().field(0).data_type(),
            &DataType::Decimal128(31, 4)
        );
        assert_eq!(batch1.schema().field(1).data_type(), &DataType::Utf8);
        let dec1 = batch1
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("Decimal128Array");
        assert_eq!(dec1.value(0), -123_400);
        assert_eq!(dec1.value(1), 0);

        append_upstream_value(
            &mut builders[0],
            &cols[0],
            &justybase_db2::Db2ValueRef::Null,
        )
        .expect("null dec");
        append_upstream_value(
            &mut builders[1],
            &cols[1],
            &justybase_db2::Db2ValueRef::Null,
        )
        .expect("null flt");
        append_upstream_value(
            &mut builders[0],
            &cols[0],
            &justybase_db2::Db2ValueRef::Decimal("123456789012345678901234567.8901"),
        )
        .expect("31-digit dec");
        append_upstream_value(
            &mut builders[1],
            &cols[1],
            &justybase_db2::Db2ValueRef::Decimal("Infinity"),
        )
        .expect("decfloat inf");

        let batch2 = finish_record_batch(&schema, &mut builders).expect("batch 2");
        assert_eq!(
            batch2.schema().field(0).data_type(),
            &DataType::Decimal128(31, 4)
        );
        let dec2 = batch2
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("Decimal128Array");
        assert!(dec2.is_null(0));
        assert_eq!(
            dec2.value(1),
            1_234_567_890_123_456_789_012_345_678_901_i128
        );
        let flt2 = batch2
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert!(flt2.is_null(0));
        assert_eq!(flt2.value(1), "Infinity");
    }

    #[tokio::test]
    async fn db2_arrow_stream_multi_batch_and_empty_schema() {
        use arrow_array::{Array, Int64Array, StringArray};
        use vertebra_db::ArrowStreamSourceExt;

        let cols = vec![
            make_col("id", Db2SqlType::BigInt),
            make_col("name", Db2SqlType::VarChar),
        ];
        let rows: Vec<Vec<justybase_db2::Db2Value>> = (1..=7_i64)
            .map(|i| {
                vec![
                    justybase_db2::Db2Value::Integer(i),
                    if i % 2 == 0 {
                        justybase_db2::Db2Value::Null
                    } else {
                        justybase_db2::Db2Value::Text(format!("row_{i}"))
                    },
                ]
            })
            .collect();
        let row_stream = InMemoryRowStream {
            columns: cols.clone(),
            rows,
            index: 0,
            fail_at: None,
        };

        let mut stream = Db2ArrowStream::from_row_stream(row_stream, 3, None);
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "name");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);

        let mut batches = Vec::new();
        while let Some(res) = stream.next_batch().await {
            let batch = res.expect("valid batch");
            assert_eq!(batch.schema(), schema);
            batches.push(batch);
        }
        assert!(stream.next_batch().await.is_none());

        let counts: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(counts, vec![3, 3, 1]);
        let first_ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array");
        assert_eq!(first_ids.value(0), 1);
        assert_eq!(first_ids.value(2), 3);
        let first_names = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(first_names.value(0), "row_1");
        assert!(first_names.is_null(1));

        let empty_rows = InMemoryRowStream {
            columns: cols,
            rows: Vec::new(),
            index: 0,
            fail_at: None,
        };
        let mut empty_stream = Db2ArrowStream::from_row_stream(empty_rows, 4, None);
        assert_eq!(empty_stream.schema(), schema);
        assert!(empty_stream.next_batch().await.is_none());
        assert!(empty_stream.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn db2_arrow_stream_error_mapping_and_cancel_handle() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;
        use vertebra_db::ArrowStreamSourceExt;

        use crate::config::parse_db2_dsn;
        use crate::secrets::Db2StagedSecrets;

        struct FlagCancel(Arc<AtomicBool>);
        impl CancelHandle for FlagCancel {
            fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
                self.0.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
        }

        assert!(matches!(
            db2_error_to_transport(Db2Error::cancelled("interrupted")),
            TransportError::Cancelled
        ));
        assert!(matches!(
            db2_error_to_transport(Db2Error::config("bad dsn")),
            TransportError::InvalidConfig(_)
        ));
        assert!(matches!(
            db2_error_to_transport(Db2Error::connection_failure("socket closed")),
            TransportError::Closed
        ));
        assert!(matches!(
            db2_error_to_transport(Db2Error::connection_failure("reset by peer")),
            TransportError::Io(_)
        ));
        assert!(matches!(
            db2_error_to_transport(Db2Error::data("decimal overflow")),
            TransportError::Io(_)
        ));

        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_handle: Arc<dyn CancelHandle> = Arc::new(FlagCancel(Arc::clone(&cancelled)));
        let failing_rows = InMemoryRowStream {
            columns: vec![make_col("n", Db2SqlType::Integer)],
            rows: vec![
                vec![justybase_db2::Db2Value::Integer(1)],
                vec![justybase_db2::Db2Value::Integer(2)],
                vec![justybase_db2::Db2Value::Integer(3)],
            ],
            index: 0,
            fail_at: Some(2),
        };
        let mut stream = Db2ArrowStream::from_row_stream(failing_rows, 2, Some(cancel_handle));
        stream
            .cancel_handle()
            .expect("cancel handle")
            .cancel()
            .await
            .expect("cancel ok");
        assert!(cancelled.load(Ordering::SeqCst));

        let first = stream
            .next_batch()
            .await
            .expect("batch 1")
            .expect("ok batch 1");
        assert_eq!(first.num_rows(), 2);
        let err = stream
            .next_batch()
            .await
            .expect("error at row 2")
            .expect_err("mid-stream failure");
        assert!(matches!(err, TransportError::Io(_)));
        assert!(stream.next_batch().await.is_none());

        // Exercise the native Db2CancelHandle CancelHandle impl directly.
        let cfg = parse_db2_dsn("db2://u:p@h/DB").expect("parse");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let native_cancel = Db2CancelHandle::unsupported(Duration::from_secs(5), secrets);
        let err = CancelHandle::cancel(&native_cancel)
            .await
            .expect_err("unsupported interrupt handle must error");
        assert!(matches!(err, TransportError::Io(_)));
        native_cancel.mark_closed();
        CancelHandle::cancel(&native_cancel)
            .await
            .expect("closed cancel handle is no-op");
    }
}
