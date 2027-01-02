//! Zero-copy `VTBARROW` POSIX shared-memory Arrow IPC materialization and `ShmCapsule` handoff
//! for `vertebra-mssql`.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::Datelike;
use tiberius::ColumnType;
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
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(2).name(), "active");
        assert_eq!(schema.field(2).data_type(), &DataType::Boolean);

        let b1 = stream.next_batch().await.expect("batch 1").expect("ok");
        assert_eq!(b1.num_rows(), 2);
        let b2 = stream.next_batch().await.expect("batch 2").expect("ok");
        assert_eq!(b2.num_rows(), 1);
        assert!(stream.next_batch().await.is_none());
        assert!(stream.next_batch().await.is_none());

        // Zero-row query preserves schema.
        let mut empty = MssqlArrowStream::from_rows(&res.columns, Vec::new(), 4, None);
        assert_eq!(empty.schema(), schema);
        assert!(empty.next_batch().await.is_none());
        assert_eq!(empty.schema(), schema);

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
}
