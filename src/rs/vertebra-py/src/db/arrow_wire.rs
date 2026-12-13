//! Encode Arrow IPC batches without constructing Python rows.
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, FixedSizeListArray, Float16Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, RecordBatch, RecordBatchReader, StringArray, StringViewArray,
    StructArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, TimeUnit};
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireOutputFormat, encode_rows, write_json_cell,
};

use super::arrow_ipc::GuardedIpcReader;

struct ArrowRows {
    names: Vec<String>,
    batches: Vec<(usize, RecordBatch)>,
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
    let mut batches = Vec::new();
    let mut rows = 0usize;
    for batch in reader {
        let batch = batch.map_err(|err| err.to_string())?;
        if batch.num_rows() != 0 {
            let offset = rows;
            rows = rows
                .checked_add(batch.num_rows())
                .ok_or("Arrow row count overflow")?;
            batches.push((offset, batch));
        }
    }
    encode_rows(
        &ArrowRows {
            names,
            batches,
            rows,
        },
        format,
    )
}

impl RowWireEncoder for ArrowRows {
    fn column_names(&self) -> &[String] {
        &self.names
    }
    fn row_count(&self) -> usize {
        self.rows
    }
    fn encode_row(&self, index: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        let end = self.batches.partition_point(|(start, _)| *start <= index);
        let (start, batch) = &self.batches[end - 1];
        for (col, array) in batch.columns().iter().enumerate() {
            emit(array.as_ref(), index - start, &mut |cell| {
                sink.write_cell(col, cell)
            })?;
        }
        Ok(())
    }
}

type Emit<'a> = dyn FnMut(WireCell<'_>) -> Result<(), String> + 'a;

fn emit(array: &dyn Array, row: usize, write: &mut Emit<'_>) -> Result<(), String> {
    if array.is_null(row) {
        return write(WireCell::Null);
    }
    macro_rules! column {
        ($ty:ty) => {
            array
                .as_any()
                .downcast_ref::<$ty>()
                .ok_or("Arrow array does not match its schema")?
        };
    }
    macro_rules! timestamp {
        ($ty:ty, $zone:expr) => {{
            let column = column!($ty);
            let text = if let Some(zone) = $zone {
                let tz = zone
                    .parse()
                    .map_err(|_| format!("Invalid Arrow timezone {zone}"))?;
                column
                    .value_as_datetime_with_tz(row, tz)
                    .ok_or("Invalid Arrow timestamp")?
                    .to_rfc3339()
            } else {
                let value = column
                    .value_as_datetime(row)
                    .ok_or("Invalid Arrow timestamp")?;
                format!("{value:?}")
            };
            write(WireCell::DateIso(&text))
        }};
    }
    match array.data_type() {
        DataType::Null => write(WireCell::Null),
        DataType::Boolean => write(WireCell::Bool(column!(BooleanArray).value(row))),
        DataType::Int8 => write(WireCell::I64(column!(Int8Array).value(row).into())),
        DataType::Int16 => write(WireCell::I64(column!(Int16Array).value(row).into())),
        DataType::Int32 => write(WireCell::I64(column!(Int32Array).value(row).into())),
        DataType::Int64 => write(WireCell::I64(column!(Int64Array).value(row))),
        DataType::UInt8 => write(WireCell::U64(column!(UInt8Array).value(row).into())),
        DataType::UInt16 => write(WireCell::U64(column!(UInt16Array).value(row).into())),
        DataType::UInt32 => write(WireCell::U64(column!(UInt32Array).value(row).into())),
        DataType::UInt64 => write(WireCell::U64(column!(UInt64Array).value(row))),
        DataType::Float16 => write(WireCell::F64(column!(Float16Array).value(row).to_f64())),
        DataType::Float32 => write(WireCell::F64(column!(Float32Array).value(row).into())),
        DataType::Float64 => write(WireCell::F64(column!(Float64Array).value(row))),
        DataType::Utf8 => write(WireCell::Str(column!(StringArray).value(row))),
        DataType::LargeUtf8 => write(WireCell::Str(column!(LargeStringArray).value(row))),
        DataType::Utf8View => write(WireCell::Str(column!(StringViewArray).value(row))),
        DataType::Binary => write(WireCell::Bytes(column!(BinaryArray).value(row))),
        DataType::LargeBinary => write(WireCell::Bytes(column!(LargeBinaryArray).value(row))),
        DataType::BinaryView => write(WireCell::Bytes(column!(BinaryViewArray).value(row))),
        DataType::FixedSizeBinary(_) => {
            write(WireCell::Bytes(column!(FixedSizeBinaryArray).value(row)))
        }
        DataType::Decimal128(..) => write(WireCell::DecimalStr(
            &column!(Decimal128Array).value_as_string(row),
        )),
        DataType::Decimal256(..) => write(WireCell::DecimalStr(
            &column!(Decimal256Array).value_as_string(row),
        )),
        DataType::Date32 => write(WireCell::DateIso(
            &column!(Date32Array)
                .value_as_date(row)
                .ok_or("Invalid Date32")?
                .to_string(),
        )),
        DataType::Date64 => write(WireCell::DateIso(
            &column!(Date64Array)
                .value_as_date(row)
                .ok_or("Invalid Date64")?
                .to_string(),
        )),
        DataType::Timestamp(TimeUnit::Second, zone) => timestamp!(TimestampSecondArray, zone),
        DataType::Timestamp(TimeUnit::Millisecond, zone) => {
            timestamp!(TimestampMillisecondArray, zone)
        }
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            timestamp!(TimestampMicrosecondArray, zone)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, zone) => {
            timestamp!(TimestampNanosecondArray, zone)
        }
        DataType::List(_) => list(column!(ListArray).value(row).as_ref(), write),
        DataType::LargeList(_) => list(column!(LargeListArray).value(row).as_ref(), write),
        DataType::FixedSizeList(..) => list(column!(FixedSizeListArray).value(row).as_ref(), write),
        DataType::Struct(fields) => {
            let values = column!(StructArray);
            let mut json = vec![b'{'];
            for (i, field) in fields.iter().enumerate() {
                if i != 0 {
                    json.push(b',');
                }
                write_json_cell(&mut json, WireCell::Str(field.name()))?;
                json.push(b':');
                emit(values.column(i).as_ref(), row, &mut |cell| {
                    write_json_cell(&mut json, cell)
                })?;
            }
            json.push(b'}');
            write(WireCell::RawJson(&json))
        }
        other => Err(format!("Unsupported Arrow result type {other}")),
    }
}

fn list(items: &dyn Array, write: &mut Emit<'_>) -> Result<(), String> {
    let mut json = vec![b'['];
    for row in 0..items.len() {
        if row != 0 {
            json.push(b',');
        }
        emit(items, row, &mut |cell| write_json_cell(&mut json, cell))?;
    }
    json.push(b']');
    write(WireCell::RawJson(&json))
}
