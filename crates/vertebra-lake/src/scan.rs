//! Typed scalar values, scan predicates, scan planning, and fluent [`TableScanBuilder`].

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use serde::{Deserialize, Serialize};
use vertebra_db::{
    ArrowIpcDelivery, ArrowStreamSource, ArrowStreamSourceExt, CancelHandle, FFI_ArrowArrayStream,
    ThresholdArrowBatchWriter, export_stream_ffi,
};
use vertebra_storage::store::ObjectStoreEngine;

use crate::catalog::{DataFileEntry, LakeTable};
use crate::error::LakeError;
use crate::parquet_io::ParquetScanStream;

const DEFAULT_BATCH_SIZE: usize = 8192;
const DEFAULT_SHM_INLINE_THRESHOLD_ROWS: usize = 256;
const DEFAULT_SHM_INITIAL_CAPACITY: usize = 64 * 1024;

/// Format-neutral typed scalar value used in scan predicates, partition values, and column bounds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ScalarValue {
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Decimal128 {
        value: i128,
        precision: u8,
        scale: i8,
    },
    String(String),
    Binary(Vec<u8>),
    Date32(i32),
    Time64Micros(i64),
    TimestampMicros(i64),
    Uuid([u8; 16]),
}

impl ScalarValue {
    /// Return `true` if this value is a floating-point NaN.
    #[must_use]
    pub fn is_nan(&self) -> bool {
        match self {
            Self::Float32(v) => v.is_nan(),
            Self::Float64(v) => v.is_nan(),
            _ => false,
        }
    }

    /// Compare two scalar values when their types are compatible, returning `None` for incomparable
    /// pairs or NaN values so pruning stays strictly conservative.
    #[must_use]
    pub fn partial_cmp_compatible(&self, other: &Self) -> Option<Ordering> {
        if self.is_nan() || other.is_nan() {
            return None;
        }
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::Int32(a), Self::Int32(b)) => Some(a.cmp(b)),
            (Self::Int64(a), Self::Int64(b)) => Some(a.cmp(b)),
            (Self::Int32(a), Self::Int64(b)) => Some(i64::from(*a).cmp(b)),
            (Self::Int64(a), Self::Int32(b)) => Some(a.cmp(&i64::from(*b))),
            (Self::Float32(a), Self::Float32(b)) => a.partial_cmp(b),
            (Self::Float64(a), Self::Float64(b)) => a.partial_cmp(b),
            (Self::Float32(a), Self::Float64(b)) => f64::from(*a).partial_cmp(b),
            (Self::Float64(a), Self::Float32(b)) => a.partial_cmp(&f64::from(*b)),
            (
                Self::Decimal128 {
                    value: a,
                    scale: sa,
                    ..
                },
                Self::Decimal128 {
                    value: b,
                    scale: sb,
                    ..
                },
            ) if sa == sb => Some(a.cmp(b)),
            (Self::String(a), Self::String(b)) => Some(a.cmp(b)),
            (Self::Binary(a), Self::Binary(b)) => Some(a.cmp(b)),
            (Self::Date32(a), Self::Date32(b)) => Some(a.cmp(b)),
            (Self::Time64Micros(a), Self::Time64Micros(b)) => Some(a.cmp(b)),
            (Self::TimestampMicros(a), Self::TimestampMicros(b)) => Some(a.cmp(b)),
            (Self::Uuid(a), Self::Uuid(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

/// Composable scan predicate used for file, manifest, and row-group pruning.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ScanFilter {
    Eq {
        column: String,
        value: ScalarValue,
    },
    Ne {
        column: String,
        value: ScalarValue,
    },
    Lt {
        column: String,
        value: ScalarValue,
    },
    Le {
        column: String,
        value: ScalarValue,
    },
    Gt {
        column: String,
        value: ScalarValue,
    },
    Ge {
        column: String,
        value: ScalarValue,
    },
    In {
        column: String,
        values: Vec<ScalarValue>,
    },
    IsNull {
        column: String,
    },
    IsNotNull {
        column: String,
    },
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
}

impl ScanFilter {
    /// Combine two filters with logical AND.
    #[must_use]
    pub fn and(self, rhs: Self) -> Self {
        Self::And(Box::new(self), Box::new(rhs))
    }

    /// Combine two filters with logical OR.
    #[must_use]
    pub fn or(self, rhs: Self) -> Self {
        Self::Or(Box::new(self), Box::new(rhs))
    }

    /// Negate this filter.
    #[must_use]
    pub fn negate(self) -> Self {
        Self::Not(Box::new(self))
    }
}

/// Input parameters passed to [`LakeTable::plan_scan`].
#[derive(Clone, Debug, Default)]
pub struct ScanRequest {
    pub columns: Option<Vec<String>>,
    pub filter: Option<ScanFilter>,
    pub snapshot_id: Option<i64>,
    pub as_of_timestamp_ms: Option<i64>,
    pub batch_size: usize,
    pub limit: Option<usize>,
}

/// Materialized scan plan produced by a [`LakeTable`] implementation.
#[derive(Clone)]
pub struct ScanPlan {
    pub store: Arc<ObjectStoreEngine>,
    pub schema: SchemaRef,
    pub files: Vec<DataFileEntry>,
    pub inlined_batches: Vec<RecordBatch>,
    pub columns: Option<Vec<String>>,
    pub filter: Option<ScanFilter>,
    pub batch_size: usize,
    pub limit: Option<usize>,
}

/// Fluent builder for streaming table scans into Arrow streams, C ABI streams, or `VTBARROW` SHM.
pub struct TableScanBuilder {
    table: Arc<dyn LakeTable>,
    columns: Option<Vec<String>>,
    filter: Option<ScanFilter>,
    snapshot_id: Option<i64>,
    as_of_timestamp_ms: Option<i64>,
    batch_size: usize,
    limit: Option<usize>,
    cancel_handle: Option<Arc<dyn CancelHandle>>,
}

impl TableScanBuilder {
    /// Create a scan builder targeting `table`.
    #[must_use]
    pub fn new(table: Arc<dyn LakeTable>) -> Self {
        Self {
            table,
            columns: None,
            filter: None,
            snapshot_id: None,
            as_of_timestamp_ms: None,
            batch_size: DEFAULT_BATCH_SIZE,
            limit: None,
            cancel_handle: None,
        }
    }

    /// Project only the named columns in the requested order.
    #[must_use]
    pub fn select_columns(mut self, columns: Vec<String>) -> Self {
        self.columns = Some(columns);
        self
    }

    /// Attach a pruning filter predicate.
    #[must_use]
    pub fn filter(mut self, filter: ScanFilter) -> Self {
        self.filter = Some(match self.filter {
            Some(existing) => existing.and(filter),
            None => filter,
        });
        self
    }

    /// Pin the scan to a specific snapshot ID.
    #[must_use]
    pub fn snapshot_id(mut self, snapshot_id: i64) -> Self {
        self.snapshot_id = Some(snapshot_id);
        self
    }

    /// Pin the scan to the latest snapshot at or before `timestamp_ms`.
    #[must_use]
    pub fn as_of_timestamp_ms(mut self, timestamp_ms: i64) -> Self {
        self.as_of_timestamp_ms = Some(timestamp_ms);
        self
    }

    /// Set the target `RecordBatch` row batch size (minimum 1).
    #[must_use]
    pub fn batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    /// Cap the total number of output rows yielded by the scan.
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Attach an external [`CancelHandle`] to abort the scan stream on demand.
    #[must_use]
    pub fn cancel_handle(mut self, handle: Arc<dyn CancelHandle>) -> Self {
        self.cancel_handle = Some(handle);
        self
    }

    /// Build the [`ScanRequest`] after validating mutually exclusive time-travel options.
    pub fn build_request(&self) -> Result<ScanRequest, LakeError> {
        if self.snapshot_id.is_some() && self.as_of_timestamp_ms.is_some() {
            return Err(LakeError::InvalidInput(
                "cannot specify both snapshot_id and as_of_timestamp_ms".to_string(),
            ));
        }
        Ok(ScanRequest {
            columns: self.columns.clone(),
            filter: self.filter.clone(),
            snapshot_id: self.snapshot_id,
            as_of_timestamp_ms: self.as_of_timestamp_ms,
            batch_size: self.batch_size,
            limit: self.limit,
        })
    }

    /// Plan and execute this scan, returning a pure-Rust [`ArrowStreamSource`].
    pub async fn to_arrow_stream(self) -> Result<Box<dyn ArrowStreamSource>, LakeError> {
        let req = self.build_request()?;
        let plan = self.table.plan_scan(&req).await?;
        let stream = ParquetScanStream::from_plan(plan, self.cancel_handle)?;
        Ok(Box::new(stream))
    }

    /// Plan and export this scan across the Arrow C Stream Interface (`FFI_ArrowArrayStream`).
    pub async fn to_c_stream(self) -> Result<FFI_ArrowArrayStream, LakeError> {
        let stream = self.to_arrow_stream().await?;
        Ok(export_stream_ffi(stream))
    }

    /// Plan and materialize this scan into a `VTBARROW` shared-memory or inline Arrow IPC delivery.
    pub async fn to_shm_ipc(
        self,
        shm_name_hint: Option<&str>,
    ) -> Result<ArrowIpcDelivery, LakeError> {
        self.to_shm_ipc_with_threshold(shm_name_hint, DEFAULT_SHM_INLINE_THRESHOLD_ROWS)
            .await
    }

    /// Plan and materialize this scan into `VTBARROW` SHM using an explicit inline row threshold.
    pub async fn to_shm_ipc_with_threshold(
        self,
        shm_name_hint: Option<&str>,
        inline_threshold_rows: usize,
    ) -> Result<ArrowIpcDelivery, LakeError> {
        let mut stream = self.to_arrow_stream().await?;
        let schema = stream.schema();
        let shm_name = shm_name_hint.map_or_else(
            || vertebra_db::arrow_shm::next_shm_name("vtblake", '-'),
            vertebra_db::normalize_shm_name,
        );
        let mut writer = ThresholdArrowBatchWriter::create(
            &shm_name,
            DEFAULT_SHM_INITIAL_CAPACITY,
            &schema,
            inline_threshold_rows,
        )
        .map_err(LakeError::Arrow)?;

        while let Some(batch_res) = stream.next_batch().await {
            let batch = batch_res.map_err(LakeError::from)?;
            writer.write(&batch).map_err(LakeError::Arrow)?;
        }
        writer.finish().map_err(LakeError::Arrow)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use async_trait::async_trait;
    use bytes::Bytes;
    use vertebra_db::{ShmArrowFrameHeader, decode_ipc_bytes_to_stream, import_stream_ffi};
    use vertebra_storage::store::{BackendConfig, ObjectStoreEngine};

    use super::*;
    use crate::catalog::{TableIdentifier, TableSnapshot};
    use crate::parquet_io::{ParquetWriteOptions, write_parquet_to_storage};

    struct StaticTable {
        id: TableIdentifier,
        schema: SchemaRef,
        store: Arc<ObjectStoreEngine>,
        files: Vec<DataFileEntry>,
    }

    #[async_trait]
    impl LakeTable for StaticTable {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn identifier(&self) -> &TableIdentifier {
            &self.id
        }
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
        fn current_snapshot(&self) -> Option<TableSnapshot> {
            None
        }
        fn snapshots(&self) -> Vec<TableSnapshot> {
            Vec::new()
        }
        async fn plan_scan(&self, request: &ScanRequest) -> Result<ScanPlan, LakeError> {
            Ok(ScanPlan {
                store: Arc::clone(&self.store),
                schema: Arc::clone(&self.schema),
                files: self.files.clone(),
                inlined_batches: Vec::new(),
                columns: request.columns.clone(),
                filter: request.filter.clone(),
                batch_size: request.batch_size,
                limit: request.limit,
            })
        }
        async fn append_batches(
            &self,
            _batches: Vec<RecordBatch>,
        ) -> Result<TableSnapshot, LakeError> {
            Err(LakeError::Unsupported("static test table".to_string()))
        }
    }

    #[tokio::test]
    async fn scan_builder_rejects_ambiguous_time_travel_and_delivers_c_stream_and_shm() {
        let store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("c"),
                    Some("d"),
                ])),
            ],
        )
        .unwrap();
        let written = write_parquet_to_storage(
            &store,
            "data/part-0.parquet",
            &schema,
            &[batch],
            &ParquetWriteOptions::default(),
        )
        .await
        .unwrap();
        let table = Arc::new(StaticTable {
            id: TableIdentifier::parse("db.users").unwrap(),
            schema: Arc::clone(&schema),
            store,
            files: vec![DataFileEntry {
                path: written.path,
                file_size_bytes: written.file_size_bytes,
                record_count: written.record_count,
                partition_values: Default::default(),
                column_stats: written.column_stats,
                delete_files: Vec::new(),
            }],
        });

        // Mutually exclusive snapshot_id and as_of_timestamp_ms must fail closed.
        let err = Arc::clone(&table)
            .scan()
            .snapshot_id(1)
            .as_of_timestamp_ms(1_700_000_000_000)
            .to_arrow_stream()
            .await
            .err()
            .expect("must reject both snapshot_id and as_of_timestamp_ms");
        assert!(matches!(err, LakeError::InvalidInput(_)));

        // C Stream Interface round-trip with projection and limit.
        let c_stream = Arc::clone(&table)
            .scan()
            .select_columns(vec!["name".to_string()])
            .limit(2)
            .to_c_stream()
            .await
            .unwrap();
        let mut imported = import_stream_ffi(c_stream).unwrap();
        assert_eq!(imported.schema().fields().len(), 1);
        assert_eq!(imported.schema().field(0).name(), "name");
        let mut rows = 0usize;
        while let Some(res) = imported.next_batch().await {
            rows += res.unwrap().num_rows();
        }
        assert_eq!(rows, 2);

        // VTBARROW SHM delivery (threshold = 0 forces SHM).
        let delivery = table
            .scan()
            .to_shm_ipc_with_threshold(None, 0)
            .await
            .unwrap();
        match delivery {
            ArrowIpcDelivery::Shm {
                byte_len,
                row_count,
                region,
                ..
            } => {
                assert_eq!(row_count, 4);
                // SAFETY: The test exclusively owns `region` after `ThresholdArrowBatchWriter::finish()`.
                let slice = unsafe { region.as_slice() };
                let header = ShmArrowFrameHeader::from_slice(slice).unwrap();
                assert_eq!(header.byte_len as usize, byte_len);
                let frame = Bytes::copy_from_slice(
                    &slice[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + byte_len],
                );
                let mut decoded = decode_ipc_bytes_to_stream(frame).unwrap();
                let mut total_rows = 0usize;
                while let Some(res) = decoded.next_batch().await {
                    total_rows += res.unwrap().num_rows();
                }
                assert_eq!(total_rows, 4);
            }
            ArrowIpcDelivery::Inline { .. } => {
                panic!("threshold 0 must deliver ArrowIpcDelivery::Shm");
            }
        }
    }
}
