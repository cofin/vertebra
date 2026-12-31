//! Streaming Arrow IPC `VTBARROW` POSIX shared-memory export for `vertebra-db2`.
//!
//! Feeds borrowed `justybase_db2::Db2ValueRef<'_>` cells directly into reusable columnar Arrow
//! [`ArrayBuilder`]s without per-row `Vec<Db2CellValue>` allocations, writing bounded
//! `RecordBatch` chunks into either a single [`ShmArrowStreamWriter`] region or a lazy
//! one-region-at-a-time stream.

use std::future::Future;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::Datelike;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{
    ArrowIpcDelivery, ThresholdArrowBatchWriter, write_batches_to_shm_ipc,
};
use vertebra_db::py_broker::next_shm_name;

use crate::codecs::{Db2ColumnMeta, Db2SqlType, parse_db2_date, parse_db2_timestamp};
use crate::errors::Db2Error;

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

    match write_batches_to_shm_ipc(&shm_name, schema, batches, 0).map_err(Db2Error::internal)? {
        ArrowIpcDelivery::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } => Ok(Some((shm_name, byte_len, row_count, region))),
        ArrowIpcDelivery::Inline { .. } => {
            unreachable!("inline_threshold == 0 always delivers Shm")
        }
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
}
