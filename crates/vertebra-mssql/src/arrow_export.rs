//! Zero-copy `VTBARROW` POSIX shared-memory Arrow IPC materialization and `ShmCapsule` handoff
//! for `vertebra-mssql`.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::Datelike;
use tiberius::ColumnType;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{
    ArrowIpcDelivery, ThresholdArrowBatchWriter, write_batches_to_shm_ipc,
};
use vertebra_db::py_broker::next_shm_name;

use crate::codecs::{MssqlCellValue, MssqlColumnMeta, MssqlQueryResult, format_numeric};
use crate::errors::MssqlError;

/// Tuple `(shm_name, payload_len, row_count, Arc<ShmRegion>)` returned by `VTBARROW` materializers.
pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>);

const UNIX_EPOCH_CE_DAYS: i32 = 719_163;
const MSSQL_SHM_PREFIX: &str = "/vtb-ms";
const MSSQL_SHM_SEP: char = '-';
const MSSQL_ARROW_SHM_CAPACITY: usize = 64 * 1024;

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
        ColumnType::Daten => DataType::Date32,
        ColumnType::Datetime
        | ColumnType::Datetime4
        | ColumnType::Datetimen
        | ColumnType::Datetime2 => DataType::Timestamp(TimeUnit::Microsecond, None),
        ColumnType::DatetimeOffsetn => {
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        }
        ColumnType::BigVarBin | ColumnType::BigBinary | ColumnType::Image => DataType::Binary,
        ColumnType::Decimaln
        | ColumnType::Numericn
        | ColumnType::Guid
        | ColumnType::Timen
        | ColumnType::Xml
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
                        MssqlCellValue::Bytes(_) => return DataType::Binary,
                        MssqlCellValue::Date(_) => return DataType::Date32,
                        MssqlCellValue::DateTime(_) => {
                            return DataType::Timestamp(TimeUnit::Microsecond, None);
                        }
                        MssqlCellValue::DateTimeOffset(_) => {
                            return DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
                        }
                        MssqlCellValue::String(_)
                        | MssqlCellValue::Decimal(_)
                        | MssqlCellValue::Uuid(_)
                        | MssqlCellValue::Time(_)
                        | MssqlCellValue::Xml(_) => return DataType::Utf8,
                    }
                }
            }
            DataType::Utf8
        }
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
        .map(|(idx, col)| {
            let dt = column_to_arrow_data_type(col.column_type, rows, idx);
            Field::new(&col.name, dt, true)
        })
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
    match write_batches_to_shm_ipc(
        &shm_name,
        batch.schema_ref(),
        std::slice::from_ref(batch),
        0,
    )
    .map_err(MssqlError::data)?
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
                MssqlColumnMeta {
                    name: "id".to_string(),
                    column_type: ColumnType::Int8,
                },
                MssqlColumnMeta {
                    name: "amount".to_string(),
                    column_type: ColumnType::Decimaln,
                },
                MssqlColumnMeta {
                    name: "active".to_string(),
                    column_type: ColumnType::Bit,
                },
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
}
