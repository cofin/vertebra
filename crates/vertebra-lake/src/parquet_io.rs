//! Streaming Parquet reader/writer over `vertebra-storage`, write-time statistics, and pruning.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::task::{Context, Poll};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimestampMicrosecondType,
};
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{FutureExt, StreamExt};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::properties::WriterProperties;
use parquet::file::statistics::Statistics;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use vertebra_db::{
    ArrowStreamSource, CancelHandle, CancelSignal, ChannelArrowStreamSource, TransportError,
    poll_channel_with_cancel, wrap_cancel_with_signal,
};
use vertebra_storage::store::ObjectStoreEngine;

use crate::catalog::DataFileEntry;
use crate::error::LakeError;
use crate::scan::{ScalarValue, ScanFilter, ScanPlan};

const FOOTER_PREFETCH_BYTES: u64 = 64 * 1024;
const COALESCE_MAX_GAP_BYTES: u64 = 64 * 1024;
const COALESCE_MAX_RANGE_BYTES: u64 = 16 * 1024 * 1024;
const MULTIPART_UPLOAD_THRESHOLD_BYTES: usize = 8 * 1024 * 1024;
const MULTIPART_CHUNK_BYTES: usize = 8 * 1024 * 1024;
const SCAN_CHANNEL_CAPACITY: usize = 4;

/// Per-column statistics collected at Parquet write time or loaded from catalog metadata.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ColumnStats {
    pub field_id: i32,
    pub column_name: String,
    pub value_count: Option<u64>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
    pub lower_bound: Option<ScalarValue>,
    pub upper_bound: Option<ScalarValue>,
    pub column_size_bytes: u64,
}

/// Metadata summary returned after writing a Parquet data file to `vertebra-storage`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WrittenDataFile {
    pub path: String,
    pub file_size_bytes: u64,
    pub record_count: u64,
    pub column_stats: Vec<ColumnStats>,
}

/// Configuration for writing Parquet files via [`write_parquet_to_storage`].
#[derive(Clone, Debug)]
pub struct ParquetWriteOptions {
    pub compression: Compression,
    pub max_row_group_size: usize,
    pub field_ids: HashMap<String, i32>,
}

impl Default for ParquetWriteOptions {
    fn default() -> Self {
        Self {
            compression: Compression::ZSTD(ZstdLevel::default()),
            max_row_group_size: 122_880,
            field_ids: HashMap::new(),
        }
    }
}

/// Async Parquet reader backed directly by `Arc<ObjectStoreEngine>` (`head` + `get_range`).
///
/// Adjacent byte ranges within 64 KiB are coalesced into single range reads so every storage
/// backend supported by `vertebra-storage` (S3, GCS, Azure, OCI, local, memory) minimizes round
/// trips without exposing internal `object_store` handles.
pub struct StorageAsyncFileReader {
    store: Arc<ObjectStoreEngine>,
    path: String,
    file_size: Option<u64>,
    range_read_count: Option<Arc<AtomicU64>>,
}

impl StorageAsyncFileReader {
    /// Construct a reader for `path` inside `store`.
    #[must_use]
    pub fn new(
        store: Arc<ObjectStoreEngine>,
        path: impl Into<String>,
        file_size: Option<u64>,
    ) -> Self {
        Self {
            store,
            path: path.into(),
            file_size,
            range_read_count: None,
        }
    }

    /// Attach a counter incremented on every underlying `ObjectStoreEngine::get_range` call.
    #[must_use]
    pub fn with_range_read_counter(mut self, counter: Arc<AtomicU64>) -> Self {
        self.range_read_count = Some(counter);
        self
    }

    async fn fetch_range_internal(
        store: Arc<ObjectStoreEngine>,
        path: String,
        range: Range<u64>,
        counter: Option<Arc<AtomicU64>>,
    ) -> parquet::errors::Result<Bytes> {
        if range.start > range.end {
            return Err(parquet::errors::ParquetError::EOF(format!(
                "invalid byte range {}..{} for '{path}'",
                range.start, range.end
            )));
        }
        let len = range.end - range.start;
        if let Some(c) = counter {
            c.fetch_add(1, AtomicOrdering::Relaxed);
        }
        store
            .get_range(&path, range.start, len)
            .await
            .map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))
    }
}

impl AsyncFileReader for StorageAsyncFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        let store = Arc::clone(&self.store);
        let path = self.path.clone();
        let counter = self.range_read_count.clone();
        async move { Self::fetch_range_internal(store, path, range, counter).await }.boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        let store = Arc::clone(&self.store);
        let path = self.path.clone();
        let counter = self.range_read_count.clone();
        async move {
            if ranges.is_empty() {
                return Ok(Vec::new());
            }
            for r in &ranges {
                if r.start > r.end {
                    return Err(parquet::errors::ParquetError::EOF(format!(
                        "invalid byte range {}..{} for '{path}'",
                        r.start, r.end
                    )));
                }
            }
            let mut indexed: Vec<(usize, Range<u64>)> = ranges.into_iter().enumerate().collect();
            indexed.sort_by_key(|(_, r)| (r.start, r.end));

            type CoalescedGroup = (Range<u64>, Vec<(usize, Range<u64>)>);
            let mut groups: Vec<CoalescedGroup> = Vec::new();
            for (orig_idx, r) in indexed {
                if let Some((cur_span, members)) = groups.last_mut() {
                    let gap = r.start.saturating_sub(cur_span.end);
                    let new_end = cur_span.end.max(r.end);
                    let new_len = new_end.saturating_sub(cur_span.start);
                    if gap <= COALESCE_MAX_GAP_BYTES && new_len <= COALESCE_MAX_RANGE_BYTES {
                        cur_span.end = new_end;
                        members.push((orig_idx, r));
                        continue;
                    }
                }
                groups.push((r.clone(), vec![(orig_idx, r)]));
            }

            let total = groups.iter().map(|(_, m)| m.len()).sum();
            let mut out: Vec<Option<Bytes>> = vec![None; total];
            for (span, members) in groups {
                let data = Self::fetch_range_internal(
                    Arc::clone(&store),
                    path.clone(),
                    span.clone(),
                    counter.clone(),
                )
                .await?;
                for (orig_idx, r) in members {
                    let start = usize::try_from(r.start - span.start).map_err(|_| {
                        parquet::errors::ParquetError::EOF(format!(
                            "byte range start overflow for '{path}'"
                        ))
                    })?;
                    let end = usize::try_from(r.end - span.start).map_err(|_| {
                        parquet::errors::ParquetError::EOF(format!(
                            "byte range end overflow for '{path}'"
                        ))
                    })?;
                    if end > data.len() {
                        return Err(parquet::errors::ParquetError::EOF(format!(
                            "short read for '{path}': requested slice {start}..{end} exceeds {} fetched bytes",
                            data.len()
                        )));
                    }
                    out[orig_idx] = Some(data.slice(start..end));
                }
            }
            Ok(out.into_iter().map(|b| b.unwrap_or_default()).collect())
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let file_size = match self.file_size {
                Some(sz) => sz,
                None => {
                    let meta = self
                        .store
                        .head(&self.path)
                        .await
                        .map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))?;
                    self.file_size = Some(meta.size);
                    meta.size
                }
            };
            let reader = ParquetMetaDataReader::new()
                .with_prefetch_hint(Some(FOOTER_PREFETCH_BYTES as usize));
            let _ = options;
            let metadata = reader.load_and_finish(self, file_size).await?;
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

/// Write `batches` conforming to `schema` as a Parquet file at `path` in `store` and return
/// accurate write-time [`ColumnStats`].
pub async fn write_parquet_to_storage(
    store: &ObjectStoreEngine,
    path: &str,
    schema: &SchemaRef,
    batches: &[RecordBatch],
    opts: &ParquetWriteOptions,
) -> Result<WrittenDataFile, LakeError> {
    if schema.fields().is_empty() {
        return Err(LakeError::InvalidInput(
            "cannot write Parquet file with empty schema".to_string(),
        ));
    }

    let annotated_fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, field)| {
            let mut meta = field.metadata().clone();
            if let Some(&fid) = opts.field_ids.get(field.name()) {
                meta.insert("PARQUET:field_id".to_string(), fid.to_string());
            } else if !meta.contains_key("PARQUET:field_id") {
                meta.insert("PARQUET:field_id".to_string(), (idx + 1).to_string());
            }
            Arc::new(field.as_ref().clone().with_metadata(meta))
        })
        .collect();
    let annotated_schema = Arc::new(Schema::new_with_metadata(
        annotated_fields,
        schema.metadata().clone(),
    ));

    let props = WriterProperties::builder()
        .set_compression(opts.compression)
        .set_max_row_group_row_count(Some(opts.max_row_group_size.max(1)))
        .build();

    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, Arc::clone(&annotated_schema), Some(props))?;
    let mut total_rows = 0u64;
    for batch in batches {
        let aligned = if batch.schema().as_ref() == annotated_schema.as_ref() {
            batch.clone()
        } else {
            RecordBatch::try_new(Arc::clone(&annotated_schema), batch.columns().to_vec())?
        };
        total_rows = total_rows.saturating_add(aligned.num_rows() as u64);
        writer.write(&aligned)?;
    }
    let metadata = writer.close()?;
    let file_size_bytes = buffer.len() as u64;

    if buffer.len() > MULTIPART_UPLOAD_THRESHOLD_BYTES {
        let parts: Vec<Bytes> = buffer
            .chunks(MULTIPART_CHUNK_BYTES)
            .map(Bytes::copy_from_slice)
            .collect();
        store.put_multipart(path, parts).await?;
    } else {
        store.put(path, Bytes::from(buffer)).await?;
    }

    let column_stats = collect_column_stats(&annotated_schema, batches, &metadata);

    Ok(WrittenDataFile {
        path: path.to_string(),
        file_size_bytes,
        record_count: total_rows,
        column_stats,
    })
}

fn field_id_of(field: &Field, fallback_index: usize) -> i32 {
    field
        .metadata()
        .get("PARQUET:field_id")
        .and_then(|s| s.parse::<i32>().ok())
        .unwrap_or((fallback_index + 1) as i32)
}

fn collect_column_stats(
    schema: &Schema,
    batches: &[RecordBatch],
    metadata: &ParquetMetaData,
) -> Vec<ColumnStats> {
    let mut col_sizes: HashMap<String, u64> = HashMap::new();
    for rg in metadata.row_groups() {
        for col in rg.columns() {
            if let Some(root_name) = col.column_descr().path().parts().first() {
                let entry = col_sizes.entry(root_name.clone()).or_insert(0);
                *entry = entry.saturating_add(col.compressed_size().max(0) as u64);
            }
        }
    }

    let mut stats = Vec::with_capacity(schema.fields().len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let mut value_count = 0u64;
        let mut null_count = 0u64;
        let mut nan_count: Option<u64> =
            matches!(field.data_type(), DataType::Float32 | DataType::Float64).then_some(0);
        let mut lower: Option<ScalarValue> = None;
        let mut upper: Option<ScalarValue> = None;

        for batch in batches {
            let array = batch.column(col_idx);
            value_count = value_count.saturating_add(array.len() as u64);
            null_count = null_count.saturating_add(array.null_count() as u64);
            update_array_bounds(
                array.as_ref(),
                field,
                &mut lower,
                &mut upper,
                &mut nan_count,
            );
        }

        stats.push(ColumnStats {
            field_id: field_id_of(field, col_idx),
            column_name: field.name().clone(),
            value_count: Some(value_count),
            null_count: Some(null_count),
            nan_count,
            lower_bound: lower,
            upper_bound: upper,
            column_size_bytes: col_sizes.get(field.name()).copied().unwrap_or(0),
        });
    }
    stats
}

fn update_bounds(
    lower: &mut Option<ScalarValue>,
    upper: &mut Option<ScalarValue>,
    val: ScalarValue,
) {
    if val.is_nan() {
        return;
    }
    match lower {
        Some(cur) => {
            if val.partial_cmp_compatible(cur) == Some(Ordering::Less) {
                *cur = val.clone();
            }
        }
        None => *lower = Some(val.clone()),
    }
    match upper {
        Some(cur) => {
            if val.partial_cmp_compatible(cur) == Some(Ordering::Greater) {
                *cur = val;
            }
        }
        None => *upper = Some(val),
    }
}

fn update_array_bounds(
    array: &dyn Array,
    field: &Field,
    lower: &mut Option<ScalarValue>,
    upper: &mut Option<ScalarValue>,
    nan_count: &mut Option<u64>,
) {
    match field.data_type() {
        DataType::Boolean => {
            let arr = array.as_boolean();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(lower, upper, ScalarValue::Bool(arr.value(i)));
                }
            }
        }
        DataType::Int32 => {
            let arr = array.as_primitive::<Int32Type>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(lower, upper, ScalarValue::Int32(arr.value(i)));
                }
            }
        }
        DataType::Int64 => {
            let arr = array.as_primitive::<Int64Type>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(lower, upper, ScalarValue::Int64(arr.value(i)));
                }
            }
        }
        DataType::Float32 => {
            let arr = array.as_primitive::<Float32Type>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    let v = arr.value(i);
                    if v.is_nan() {
                        *nan_count = Some(nan_count.unwrap_or(0).saturating_add(1));
                    } else {
                        update_bounds(lower, upper, ScalarValue::Float32(v));
                    }
                }
            }
        }
        DataType::Float64 => {
            let arr = array.as_primitive::<Float64Type>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    let v = arr.value(i);
                    if v.is_nan() {
                        *nan_count = Some(nan_count.unwrap_or(0).saturating_add(1));
                    } else {
                        update_bounds(lower, upper, ScalarValue::Float64(v));
                    }
                }
            }
        }
        DataType::Decimal128(p, s) => {
            let arr = array.as_primitive::<Decimal128Type>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(
                        lower,
                        upper,
                        ScalarValue::Decimal128 {
                            value: arr.value(i),
                            precision: *p,
                            scale: *s,
                        },
                    );
                }
            }
        }
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(lower, upper, ScalarValue::String(arr.value(i).to_string()));
                }
            }
        }
        DataType::LargeUtf8 => {
            let arr = array.as_string::<i64>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(lower, upper, ScalarValue::String(arr.value(i).to_string()));
                }
            }
        }
        DataType::Binary => {
            let arr = array.as_binary::<i32>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(lower, upper, ScalarValue::Binary(arr.value(i).to_vec()));
                }
            }
        }
        DataType::FixedSizeBinary(16) => {
            let arr = array.as_fixed_size_binary();
            let is_uuid = field
                .metadata()
                .get("ARROW:extension:name")
                .is_some_and(|n| n == "arrow.uuid");
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    let bytes = arr.value(i);
                    if is_uuid && bytes.len() == 16 {
                        let mut u = [0u8; 16];
                        u.copy_from_slice(bytes);
                        update_bounds(lower, upper, ScalarValue::Uuid(u));
                    } else {
                        update_bounds(lower, upper, ScalarValue::Binary(bytes.to_vec()));
                    }
                }
            }
        }
        DataType::Date32 => {
            let arr = array.as_primitive::<Date32Type>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(lower, upper, ScalarValue::Date32(arr.value(i)));
                }
            }
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let arr = array.as_primitive::<Time64MicrosecondType>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(lower, upper, ScalarValue::Time64Micros(arr.value(i)));
                }
            }
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let arr = array.as_primitive::<TimestampMicrosecondType>();
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    update_bounds(lower, upper, ScalarValue::TimestampMicros(arr.value(i)));
                }
            }
        }
        _ => {}
    }
}

/// Evaluate whether a set of [`ColumnStats`] might contain at least one row satisfying `filter`.
///
/// Conservative: returns `true` whenever bounds are missing, incomparable, or contain NaN floats.
#[must_use]
pub fn stats_may_match(stats: &[ColumnStats], filter: &ScanFilter) -> bool {
    match filter {
        ScanFilter::And(lhs, rhs) => stats_may_match(stats, lhs) && stats_may_match(stats, rhs),
        ScanFilter::Or(lhs, rhs) => stats_may_match(stats, lhs) || stats_may_match(stats, rhs),
        ScanFilter::Not(inner) => match inner.as_ref() {
            ScanFilter::Eq { column, value } => stats_may_match(
                stats,
                &ScanFilter::Ne {
                    column: column.clone(),
                    value: value.clone(),
                },
            ),
            ScanFilter::Ne { column, value } => stats_may_match(
                stats,
                &ScanFilter::Eq {
                    column: column.clone(),
                    value: value.clone(),
                },
            ),
            ScanFilter::Lt { column, value } => stats_may_match(
                stats,
                &ScanFilter::Ge {
                    column: column.clone(),
                    value: value.clone(),
                },
            ),
            ScanFilter::Le { column, value } => stats_may_match(
                stats,
                &ScanFilter::Gt {
                    column: column.clone(),
                    value: value.clone(),
                },
            ),
            ScanFilter::Gt { column, value } => stats_may_match(
                stats,
                &ScanFilter::Le {
                    column: column.clone(),
                    value: value.clone(),
                },
            ),
            ScanFilter::Ge { column, value } => stats_may_match(
                stats,
                &ScanFilter::Lt {
                    column: column.clone(),
                    value: value.clone(),
                },
            ),
            ScanFilter::IsNull { column } => stats_may_match(
                stats,
                &ScanFilter::IsNotNull {
                    column: column.clone(),
                },
            ),
            ScanFilter::IsNotNull { column } => stats_may_match(
                stats,
                &ScanFilter::IsNull {
                    column: column.clone(),
                },
            ),
            _ => true,
        },
        ScanFilter::IsNull { column } => {
            let Some(col) = stats.iter().find(|s| s.column_name == *column) else {
                return true;
            };
            col.null_count.is_none_or(|n| n > 0)
        }
        ScanFilter::IsNotNull { column } => {
            let Some(col) = stats.iter().find(|s| s.column_name == *column) else {
                return true;
            };
            match (col.value_count, col.null_count) {
                (Some(v), Some(n)) => v > n,
                (Some(0), _) => false,
                _ => true,
            }
        }
        ScanFilter::In { column, values } => {
            if values.is_empty() {
                return false;
            }
            values.iter().any(|v| {
                stats_may_match(
                    stats,
                    &ScanFilter::Eq {
                        column: column.clone(),
                        value: v.clone(),
                    },
                )
            })
        }
        ScanFilter::Eq { column, value } => {
            if value.is_nan() {
                return true;
            }
            let Some(col) = stats.iter().find(|s| s.column_name == *column) else {
                return true;
            };
            if is_all_null(col) {
                return false;
            }
            if float_stats_may_contain_nan(col) || !bounds_are_valid(col) {
                return true;
            }
            let (Some(lo), Some(hi)) = (&col.lower_bound, &col.upper_bound) else {
                return true;
            };
            let cmp_lo = value.partial_cmp_compatible(lo);
            let cmp_hi = value.partial_cmp_compatible(hi);
            !matches!(
                (cmp_lo, cmp_hi),
                (Some(Ordering::Less), _) | (_, Some(Ordering::Greater))
            )
        }
        ScanFilter::Ne { column, value } => {
            if value.is_nan() {
                return true;
            }
            let Some(col) = stats.iter().find(|s| s.column_name == *column) else {
                return true;
            };
            if col.null_count.is_none_or(|n| n > 0)
                || float_stats_may_contain_nan(col)
                || !bounds_are_valid(col)
            {
                return true;
            }
            let (Some(lo), Some(hi)) = (&col.lower_bound, &col.upper_bound) else {
                return true;
            };
            !(lo.partial_cmp_compatible(hi) == Some(Ordering::Equal)
                && value.partial_cmp_compatible(lo) == Some(Ordering::Equal))
        }
        ScanFilter::Lt { column, value } => {
            if value.is_nan() {
                return true;
            }
            let Some(col) = stats.iter().find(|s| s.column_name == *column) else {
                return true;
            };
            if is_all_null(col) {
                return false;
            }
            if float_stats_may_contain_nan(col) || !bounds_are_valid(col) {
                return true;
            }
            let Some(lo) = &col.lower_bound else {
                return true;
            };
            !matches!(
                lo.partial_cmp_compatible(value),
                Some(Ordering::Greater | Ordering::Equal)
            )
        }
        ScanFilter::Le { column, value } => {
            if value.is_nan() {
                return true;
            }
            let Some(col) = stats.iter().find(|s| s.column_name == *column) else {
                return true;
            };
            if is_all_null(col) {
                return false;
            }
            if float_stats_may_contain_nan(col) || !bounds_are_valid(col) {
                return true;
            }
            let Some(lo) = &col.lower_bound else {
                return true;
            };
            !matches!(lo.partial_cmp_compatible(value), Some(Ordering::Greater))
        }
        ScanFilter::Gt { column, value } => {
            if value.is_nan() {
                return true;
            }
            let Some(col) = stats.iter().find(|s| s.column_name == *column) else {
                return true;
            };
            if is_all_null(col) {
                return false;
            }
            if float_stats_may_contain_nan(col) || !bounds_are_valid(col) {
                return true;
            }
            let Some(hi) = &col.upper_bound else {
                return true;
            };
            !matches!(
                hi.partial_cmp_compatible(value),
                Some(Ordering::Less | Ordering::Equal)
            )
        }
        ScanFilter::Ge { column, value } => {
            if value.is_nan() {
                return true;
            }
            let Some(col) = stats.iter().find(|s| s.column_name == *column) else {
                return true;
            };
            if is_all_null(col) {
                return false;
            }
            if float_stats_may_contain_nan(col) || !bounds_are_valid(col) {
                return true;
            }
            let Some(hi) = &col.upper_bound else {
                return true;
            };
            !matches!(hi.partial_cmp_compatible(value), Some(Ordering::Less))
        }
    }
}

fn bounds_are_valid(col: &ColumnStats) -> bool {
    match (&col.lower_bound, &col.upper_bound) {
        (Some(lo), Some(hi)) => matches!(
            lo.partial_cmp_compatible(hi),
            Some(Ordering::Less | Ordering::Equal)
        ),
        _ => true,
    }
}

fn is_all_null(col: &ColumnStats) -> bool {
    matches!((col.value_count, col.null_count), (Some(v), Some(n)) if v > 0 && n == v)
}

fn float_stats_may_contain_nan(col: &ColumnStats) -> bool {
    if col.nan_count.is_some_and(|n| n > 0) {
        return true;
    }
    let is_float = matches!(
        (&col.lower_bound, &col.upper_bound),
        (Some(ScalarValue::Float32(_) | ScalarValue::Float64(_)), _)
            | (_, Some(ScalarValue::Float32(_) | ScalarValue::Float64(_)))
    );
    if !is_float {
        return false;
    }
    match col.nan_count {
        Some(0) => false,
        Some(_) | None => true,
    }
}

/// Filter `files` conservatively using each file's [`ColumnStats`].
#[must_use]
pub fn prune_data_files<'a>(
    files: &'a [DataFileEntry],
    filter: Option<&ScanFilter>,
) -> Vec<&'a DataFileEntry> {
    let Some(pred) = filter else {
        return files.iter().collect();
    };
    files
        .iter()
        .filter(|entry| stats_may_match(&entry.column_stats, pred))
        .collect()
}

fn row_group_column_stats(rg: &RowGroupMetaData, schema: &Schema) -> Vec<ColumnStats> {
    let num_rows = rg.num_rows().max(0) as u64;
    let mut out = Vec::with_capacity(schema.fields().len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let Some(chunk) = rg.columns().iter().find(|c| {
            c.column_descr().path().parts().first().map(String::as_str) == Some(field.name())
        }) else {
            continue;
        };
        let Some(st) = chunk.statistics() else {
            continue;
        };
        let null_count = st.null_count_opt();
        let (lower_bound, upper_bound) = parquet_stats_to_scalars(st, field);
        let is_float = matches!(field.data_type(), DataType::Float32 | DataType::Float64);
        out.push(ColumnStats {
            field_id: field_id_of(field, col_idx),
            column_name: field.name().clone(),
            value_count: Some(num_rows),
            null_count,
            // Parquet row-group statistics do not track NaN counts reliably, so stay conservative.
            nan_count: if is_float { None } else { Some(0) },
            lower_bound,
            upper_bound,
            column_size_bytes: chunk.compressed_size().max(0) as u64,
        });
    }
    out
}

fn parquet_stats_to_scalars(
    stats: &Statistics,
    field: &Field,
) -> (Option<ScalarValue>, Option<ScalarValue>) {
    match stats {
        Statistics::Boolean(s) => match field.data_type() {
            DataType::Boolean => (
                s.min_opt().copied().map(ScalarValue::Bool),
                s.max_opt().copied().map(ScalarValue::Bool),
            ),
            _ => (None, None),
        },
        Statistics::Int32(s) => match field.data_type() {
            DataType::Date32 => (
                s.min_opt().copied().map(ScalarValue::Date32),
                s.max_opt().copied().map(ScalarValue::Date32),
            ),
            DataType::Int8 | DataType::Int16 | DataType::Int32 => (
                s.min_opt().copied().map(ScalarValue::Int32),
                s.max_opt().copied().map(ScalarValue::Int32),
            ),
            DataType::Decimal128(p, sc) => (
                s.min_opt().copied().map(|v| ScalarValue::Decimal128 {
                    value: i128::from(v),
                    precision: *p,
                    scale: *sc,
                }),
                s.max_opt().copied().map(|v| ScalarValue::Decimal128 {
                    value: i128::from(v),
                    precision: *p,
                    scale: *sc,
                }),
            ),
            _ => (None, None),
        },
        Statistics::Int64(s) => match field.data_type() {
            DataType::Time64(TimeUnit::Microsecond) => (
                s.min_opt().copied().map(ScalarValue::Time64Micros),
                s.max_opt().copied().map(ScalarValue::Time64Micros),
            ),
            DataType::Timestamp(TimeUnit::Microsecond, _) => (
                s.min_opt().copied().map(ScalarValue::TimestampMicros),
                s.max_opt().copied().map(ScalarValue::TimestampMicros),
            ),
            DataType::Int64 => (
                s.min_opt().copied().map(ScalarValue::Int64),
                s.max_opt().copied().map(ScalarValue::Int64),
            ),
            DataType::Decimal128(p, sc) => (
                s.min_opt().copied().map(|v| ScalarValue::Decimal128 {
                    value: i128::from(v),
                    precision: *p,
                    scale: *sc,
                }),
                s.max_opt().copied().map(|v| ScalarValue::Decimal128 {
                    value: i128::from(v),
                    precision: *p,
                    scale: *sc,
                }),
            ),
            _ => (None, None),
        },
        Statistics::Float(s) => match field.data_type() {
            DataType::Float32 => (
                s.min_opt().copied().map(ScalarValue::Float32),
                s.max_opt().copied().map(ScalarValue::Float32),
            ),
            _ => (None, None),
        },
        Statistics::Double(s) => match field.data_type() {
            DataType::Float64 => (
                s.min_opt().copied().map(ScalarValue::Float64),
                s.max_opt().copied().map(ScalarValue::Float64),
            ),
            _ => (None, None),
        },
        Statistics::ByteArray(s) => match field.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => (
                s.min_opt()
                    .and_then(|b| std::str::from_utf8(b.data()).ok())
                    .map(|v| ScalarValue::String(v.to_string())),
                s.max_opt()
                    .and_then(|b| std::str::from_utf8(b.data()).ok())
                    .map(|v| ScalarValue::String(v.to_string())),
            ),
            DataType::Binary | DataType::LargeBinary => (
                s.min_opt().map(|b| ScalarValue::Binary(b.data().to_vec())),
                s.max_opt().map(|b| ScalarValue::Binary(b.data().to_vec())),
            ),
            DataType::Decimal128(p, sc) => (
                s.min_opt()
                    .and_then(|b| crate::partition::minimal_be_bytes_to_i128(b.data()).ok())
                    .map(|v| ScalarValue::Decimal128 {
                        value: v,
                        precision: *p,
                        scale: *sc,
                    }),
                s.max_opt()
                    .and_then(|b| crate::partition::minimal_be_bytes_to_i128(b.data()).ok())
                    .map(|v| ScalarValue::Decimal128 {
                        value: v,
                        precision: *p,
                        scale: *sc,
                    }),
            ),
            _ => (None, None),
        },
        Statistics::FixedLenByteArray(s) => match field.data_type() {
            DataType::Decimal128(p, sc) => (
                s.min_opt()
                    .and_then(|b| crate::partition::minimal_be_bytes_to_i128(b.data()).ok())
                    .map(|v| ScalarValue::Decimal128 {
                        value: v,
                        precision: *p,
                        scale: *sc,
                    }),
                s.max_opt()
                    .and_then(|b| crate::partition::minimal_be_bytes_to_i128(b.data()).ok())
                    .map(|v| ScalarValue::Decimal128 {
                        value: v,
                        precision: *p,
                        scale: *sc,
                    }),
            ),
            DataType::FixedSizeBinary(16)
                if field
                    .metadata()
                    .get("ARROW:extension:name")
                    .is_some_and(|n| n == "arrow.uuid") =>
            {
                let to_uuid = |b: &parquet::data_type::FixedLenByteArray| -> Option<ScalarValue> {
                    if b.data().len() == 16 {
                        let mut u = [0u8; 16];
                        u.copy_from_slice(b.data());
                        Some(ScalarValue::Uuid(u))
                    } else {
                        None
                    }
                };
                (s.min_opt().and_then(to_uuid), s.max_opt().and_then(to_uuid))
            }
            DataType::FixedSizeBinary(_) | DataType::Binary | DataType::LargeBinary => (
                s.min_opt().map(|b| ScalarValue::Binary(b.data().to_vec())),
                s.max_opt().map(|b| ScalarValue::Binary(b.data().to_vec())),
            ),
            _ => (None, None),
        },
        Statistics::Int96(_) => (None, None),
    }
}

/// Return the indices of row groups in `metadata` that may contain rows satisfying `filter`.
#[must_use]
pub fn prune_row_groups(
    metadata: &ParquetMetaData,
    schema: &Schema,
    filter: Option<&ScanFilter>,
) -> Vec<usize> {
    let total = metadata.num_row_groups();
    let Some(pred) = filter else {
        return (0..total).collect();
    };
    (0..total)
        .filter(|&rg_idx| {
            let rg_stats = row_group_column_stats(metadata.row_group(rg_idx), schema);
            stats_may_match(&rg_stats, pred)
        })
        .collect()
}

/// Load position-delete row indices keyed by normalized data file path from Parquet delete files.
///
/// Expects Iceberg / DuckLake position-delete Parquet files containing columns `file_path` (UTF-8)
/// and `pos` (Int64).
pub async fn load_position_deletes(
    store: &Arc<ObjectStoreEngine>,
    delete_files: &[String],
) -> Result<HashMap<String, BTreeSet<u64>>, LakeError> {
    let mut deletes: HashMap<String, BTreeSet<u64>> = HashMap::new();
    for path in delete_files {
        let reader = StorageAsyncFileReader::new(Arc::clone(store), path.clone(), None);
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
        let mut stream = builder.build()?;
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            let fp_idx = batch.schema().index_of("file_path").map_err(|_| {
                LakeError::InvalidSchema(format!(
                    "position delete file '{path}' missing 'file_path' column"
                ))
            })?;
            let pos_idx = batch.schema().index_of("pos").map_err(|_| {
                LakeError::InvalidSchema(format!(
                    "position delete file '{path}' missing 'pos' column"
                ))
            })?;
            let fp_col = batch.column(fp_idx);
            let pos_raw = batch.column(pos_idx);
            if pos_raw.data_type() != &DataType::Int64 {
                return Err(LakeError::InvalidSchema(format!(
                    "unsupported pos column type {:?} in position delete file '{path}'; expected Int64",
                    pos_raw.data_type()
                )));
            }
            let pos_col = pos_raw.as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                if fp_col.is_null(row) || pos_col.is_null(row) {
                    continue;
                }
                let target_path = match fp_col.data_type() {
                    DataType::Utf8 => fp_col.as_string::<i32>().value(row).to_string(),
                    DataType::LargeUtf8 => fp_col.as_string::<i64>().value(row).to_string(),
                    other => {
                        return Err(LakeError::InvalidSchema(format!(
                            "unsupported file_path type {other:?} in position delete file '{path}'"
                        )));
                    }
                };
                let normalized_target = normalize_delete_path(&target_path);
                let pos = pos_col.value(row);
                if pos >= 0 {
                    deletes
                        .entry(normalized_target)
                        .or_default()
                        .insert(pos as u64);
                }
            }
        }
    }
    Ok(deletes)
}

/// Remove rows whose file-relative position (`row_offset + idx`) appears in `delete_positions`.
pub fn filter_batch_by_position_deletes(
    batch: RecordBatch,
    row_offset: u64,
    delete_positions: &BTreeSet<u64>,
) -> Result<RecordBatch, LakeError> {
    if delete_positions.is_empty() || batch.num_rows() == 0 {
        return Ok(batch);
    }
    let end = row_offset.saturating_add(batch.num_rows() as u64);
    let has_overlap = delete_positions.range(row_offset..end).next().is_some();
    if !has_overlap {
        return Ok(batch);
    }
    let mask: BooleanArray = (0..batch.num_rows())
        .map(|i| Some(!delete_positions.contains(&(row_offset + i as u64))))
        .collect();
    filter_record_batch(&batch, &mask).map_err(LakeError::from)
}

/// Project `batch` to `columns` (preserving requested order) or return `batch` unchanged.
fn project_batch_by_names(
    batch: &RecordBatch,
    columns: Option<&[String]>,
) -> Result<RecordBatch, LakeError> {
    let Some(cols) = columns else {
        return Ok(batch.clone());
    };
    let schema = batch.schema();
    let mut indices = Vec::with_capacity(cols.len());
    for name in cols {
        let idx = schema
            .index_of(name)
            .map_err(|_| LakeError::InvalidInput(format!("unknown column '{name}'")))?;
        indices.push(idx);
    }
    batch.project(&indices).map_err(LakeError::from)
}

fn resolve_projected_schema(
    schema: &SchemaRef,
    columns: Option<&[String]>,
) -> Result<SchemaRef, LakeError> {
    let Some(cols) = columns else {
        return Ok(Arc::clone(schema));
    };
    let mut fields = Vec::with_capacity(cols.len());
    for name in cols {
        let idx = schema
            .index_of(name)
            .map_err(|_| LakeError::InvalidInput(format!("unknown column '{name}'")))?;
        fields.push(Arc::new(schema.field(idx).clone()));
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

struct NoopCancelHandle;

impl CancelHandle for NoopCancelHandle {
    fn cancel(&self) -> vertebra_db::BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async { Ok(()) })
    }
}

/// Streaming Arrow [`RecordBatch`] source over a planned set of Parquet files and inlined batches.
pub struct ParquetScanStream {
    schema: SchemaRef,
    channel: ChannelArrowStreamSource,
    signal: Arc<CancelSignal>,
    cancel_handle: Option<Arc<dyn CancelHandle>>,
    exhausted: bool,
}

impl ParquetScanStream {
    /// Start background prefetching of `plan` over `vertebra_db::runtime::runtime_handle()`.
    pub fn from_plan(
        plan: ScanPlan,
        external_cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, LakeError> {
        Self::from_plan_with_counter(plan, external_cancel, None)
    }

    /// Variant accepting an optional range-read counter for instrumentation and tests.
    pub fn from_plan_with_counter(
        plan: ScanPlan,
        external_cancel: Option<Arc<dyn CancelHandle>>,
        range_read_counter: Option<Arc<AtomicU64>>,
    ) -> Result<Self, LakeError> {
        let output_schema = resolve_projected_schema(&plan.schema, plan.columns.as_deref())?;
        let signal = Arc::new(CancelSignal::new());
        let inner_cancel: Arc<dyn CancelHandle> =
            external_cancel.unwrap_or_else(|| Arc::new(NoopCancelHandle));
        let cancel_handle = wrap_cancel_with_signal(&signal, Some(inner_cancel));
        let (tx, rx) = mpsc::channel(SCAN_CHANNEL_CAPACITY);

        let worker_signal = Arc::clone(&signal);
        let worker_schema = Arc::clone(&output_schema);
        vertebra_db::runtime::runtime_handle().spawn(async move {
            let res =
                run_scan_producer(plan, worker_schema, &tx, &worker_signal, range_read_counter)
                    .await;
            if let Err(err) = res {
                let _ = tx.send(Err(err.into_transport_error())).await;
            }
        });

        Ok(Self {
            schema: Arc::clone(&output_schema),
            channel: ChannelArrowStreamSource::new(output_schema, rx, None),
            signal,
            cancel_handle,
            exhausted: false,
        })
    }
}

impl ArrowStreamSource for ParquetScanStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        if self.exhausted {
            return Poll::Ready(None);
        }
        let this = self.get_mut();
        poll_channel_with_cancel(&mut this.channel, &this.signal, &mut this.exhausted, cx)
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.cancel_handle.as_ref().map(Arc::clone)
    }
}

pub(crate) fn normalize_delete_path(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Ok(parsed) = url::Url::parse(trimmed) {
        return parsed.path().trim_start_matches('/').to_string();
    }
    trimmed.trim_start_matches('/').to_string()
}

pub(crate) fn delete_paths_match(a: &str, b: &str) -> bool {
    let na = normalize_delete_path(a);
    let nb = normalize_delete_path(b);
    if na.is_empty() || nb.is_empty() {
        return false;
    }
    if na == nb {
        return true;
    }
    if na.len() > nb.len() && na.ends_with(&nb) {
        return na.as_bytes()[na.len() - nb.len() - 1] == b'/';
    }
    if nb.len() > na.len() && nb.ends_with(&na) {
        return nb.as_bytes()[nb.len() - na.len() - 1] == b'/';
    }
    false
}

fn collect_delete_positions(
    deletes: &HashMap<String, BTreeSet<u64>>,
    file_path: &str,
) -> BTreeSet<u64> {
    let mut merged = BTreeSet::new();
    for (k, v) in deletes {
        if delete_paths_match(k, file_path) {
            merged.extend(v.iter().copied());
        }
    }
    merged
}

fn collect_filter_columns(filter: &ScanFilter, out: &mut BTreeSet<String>) {
    match filter {
        ScanFilter::Eq { column, .. }
        | ScanFilter::Ne { column, .. }
        | ScanFilter::Lt { column, .. }
        | ScanFilter::Le { column, .. }
        | ScanFilter::Gt { column, .. }
        | ScanFilter::Ge { column, .. }
        | ScanFilter::In { column, .. }
        | ScanFilter::IsNull { column }
        | ScanFilter::IsNotNull { column } => {
            out.insert(column.clone());
        }
        ScanFilter::And(lhs, rhs) | ScanFilter::Or(lhs, rhs) => {
            collect_filter_columns(lhs, out);
            collect_filter_columns(rhs, out);
        }
        ScanFilter::Not(inner) => collect_filter_columns(inner, out),
    }
}

fn extract_batch_scalar(array: &dyn Array, field: &Field, row: usize) -> Option<ScalarValue> {
    if row >= array.len() || array.is_null(row) {
        return None;
    }
    match field.data_type() {
        DataType::Boolean => Some(ScalarValue::Bool(array.as_boolean().value(row))),
        DataType::Int32 => Some(ScalarValue::Int32(
            array.as_primitive::<Int32Type>().value(row),
        )),
        DataType::Int64 => Some(ScalarValue::Int64(
            array.as_primitive::<Int64Type>().value(row),
        )),
        DataType::Float32 => Some(ScalarValue::Float32(
            array.as_primitive::<Float32Type>().value(row),
        )),
        DataType::Float64 => Some(ScalarValue::Float64(
            array.as_primitive::<Float64Type>().value(row),
        )),
        DataType::Decimal128(p, s) => Some(ScalarValue::Decimal128 {
            value: array.as_primitive::<Decimal128Type>().value(row),
            precision: *p,
            scale: *s,
        }),
        DataType::Utf8 => Some(ScalarValue::String(
            array.as_string::<i32>().value(row).to_string(),
        )),
        DataType::LargeUtf8 => Some(ScalarValue::String(
            array.as_string::<i64>().value(row).to_string(),
        )),
        DataType::Binary => Some(ScalarValue::Binary(
            array.as_binary::<i32>().value(row).to_vec(),
        )),
        DataType::LargeBinary => Some(ScalarValue::Binary(
            array.as_binary::<i64>().value(row).to_vec(),
        )),
        DataType::FixedSizeBinary(16)
            if field
                .metadata()
                .get("ARROW:extension:name")
                .is_some_and(|n| n == "arrow.uuid") =>
        {
            let mut u = [0u8; 16];
            u.copy_from_slice(array.as_fixed_size_binary().value(row));
            Some(ScalarValue::Uuid(u))
        }
        DataType::FixedSizeBinary(_) => Some(ScalarValue::Binary(
            array.as_fixed_size_binary().value(row).to_vec(),
        )),
        DataType::Date32 => Some(ScalarValue::Date32(
            array.as_primitive::<Date32Type>().value(row),
        )),
        DataType::Time64(TimeUnit::Microsecond) => Some(ScalarValue::Time64Micros(
            array.as_primitive::<Time64MicrosecondType>().value(row),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Some(ScalarValue::TimestampMicros(
            array.as_primitive::<TimestampMicrosecondType>().value(row),
        )),
        _ => None,
    }
}

fn eval_filter_row(
    batch: &RecordBatch,
    filter: &ScanFilter,
    row: usize,
) -> Result<Option<bool>, LakeError> {
    match filter {
        ScanFilter::And(lhs, rhs) => {
            let l = eval_filter_row(batch, lhs, row)?;
            let r = eval_filter_row(batch, rhs, row)?;
            Ok(match (l, r) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            })
        }
        ScanFilter::Or(lhs, rhs) => {
            let l = eval_filter_row(batch, lhs, row)?;
            let r = eval_filter_row(batch, rhs, row)?;
            Ok(match (l, r) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            })
        }
        ScanFilter::Not(inner) => Ok(eval_filter_row(batch, inner, row)?.map(|b| !b)),
        ScanFilter::IsNull { column } => {
            let idx = batch.schema().index_of(column).map_err(|_| {
                LakeError::InvalidInput(format!("unknown filter column '{column}'"))
            })?;
            Ok(Some(batch.column(idx).is_null(row)))
        }
        ScanFilter::IsNotNull { column } => {
            let idx = batch.schema().index_of(column).map_err(|_| {
                LakeError::InvalidInput(format!("unknown filter column '{column}'"))
            })?;
            Ok(Some(!batch.column(idx).is_null(row)))
        }
        ScanFilter::In { column, values } => {
            let idx = batch.schema().index_of(column).map_err(|_| {
                LakeError::InvalidInput(format!("unknown filter column '{column}'"))
            })?;
            if values.is_empty() {
                return Ok(Some(false));
            }
            if batch.column(idx).is_null(row) {
                return Ok(None);
            }
            let Some(cell) =
                extract_batch_scalar(batch.column(idx).as_ref(), batch.schema().field(idx), row)
            else {
                return Ok(None);
            };
            let mut saw_incomparable = false;
            for v in values {
                match cell.partial_cmp_compatible(v) {
                    Some(Ordering::Equal) => return Ok(Some(true)),
                    Some(_) => {}
                    None => saw_incomparable = true,
                }
            }
            if saw_incomparable {
                Ok(None)
            } else {
                Ok(Some(false))
            }
        }
        ScanFilter::Eq { column, value }
        | ScanFilter::Ne { column, value }
        | ScanFilter::Lt { column, value }
        | ScanFilter::Le { column, value }
        | ScanFilter::Gt { column, value }
        | ScanFilter::Ge { column, value } => {
            let idx = batch.schema().index_of(column).map_err(|_| {
                LakeError::InvalidInput(format!("unknown filter column '{column}'"))
            })?;
            if batch.column(idx).is_null(row) {
                return Ok(None);
            }
            let Some(cell) =
                extract_batch_scalar(batch.column(idx).as_ref(), batch.schema().field(idx), row)
            else {
                return Ok(None);
            };
            let Some(ord) = cell.partial_cmp_compatible(value) else {
                return Ok(None);
            };
            Ok(Some(match filter {
                ScanFilter::Eq { .. } => ord == Ordering::Equal,
                ScanFilter::Ne { .. } => ord != Ordering::Equal,
                ScanFilter::Lt { .. } => ord == Ordering::Less,
                ScanFilter::Le { .. } => matches!(ord, Ordering::Less | Ordering::Equal),
                ScanFilter::Gt { .. } => ord == Ordering::Greater,
                ScanFilter::Ge { .. } => matches!(ord, Ordering::Greater | Ordering::Equal),
                _ => false,
            }))
        }
    }
}

/// Evaluate `filter` row-by-row against `batch`, returning only rows that match.
pub fn filter_record_batch_by_scan_filter(
    batch: RecordBatch,
    filter: Option<&ScanFilter>,
) -> Result<RecordBatch, LakeError> {
    let Some(pred) = filter else {
        return Ok(batch);
    };
    if batch.num_rows() == 0 {
        return Ok(batch);
    }
    let mut keep = Vec::with_capacity(batch.num_rows());
    let mut all_true = true;
    for row in 0..batch.num_rows() {
        let matched = eval_filter_row(&batch, pred, row)? == Some(true);
        if !matched {
            all_true = false;
        }
        keep.push(matched);
    }
    if all_true {
        return Ok(batch);
    }
    let mask = BooleanArray::from(keep);
    filter_record_batch(&batch, &mask).map_err(LakeError::from)
}

async fn run_scan_producer(
    plan: ScanPlan,
    output_schema: SchemaRef,
    tx: &mpsc::Sender<Result<RecordBatch, TransportError>>,
    signal: &CancelSignal,
    range_read_counter: Option<Arc<AtomicU64>>,
) -> Result<(), LakeError> {
    let mut remaining = plan.limit;
    let mut filter_cols = BTreeSet::new();
    if let Some(pred) = &plan.filter {
        collect_filter_columns(pred, &mut filter_cols);
    }

    // 1. Emit inlined batches (e.g. DuckLake small-write inlined rows) first.
    for batch in &plan.inlined_batches {
        if signal.is_cancelled() {
            return Err(LakeError::Cancelled);
        }
        if remaining == Some(0) {
            return Ok(());
        }
        let filtered = filter_record_batch_by_scan_filter(batch.clone(), plan.filter.as_ref())?;
        let projected = project_batch_by_names(&filtered, plan.columns.as_deref())?;
        let sliced = apply_limit(projected, &mut remaining);
        if sliced.num_rows() > 0 && tx.send(Ok(sliced)).await.is_err() {
            return Ok(());
        }
    }

    // 2. File-level pruning.
    let kept_files = prune_data_files(&plan.files, plan.filter.as_ref());

    for entry in kept_files {
        if signal.is_cancelled() {
            return Err(LakeError::Cancelled);
        }
        if remaining == Some(0) {
            return Ok(());
        }

        let delete_map = if entry.delete_files.is_empty() {
            HashMap::new()
        } else {
            load_position_deletes(&plan.store, &entry.delete_files).await?
        };
        let file_deletes = collect_delete_positions(&delete_map, &entry.path);

        let mut reader = StorageAsyncFileReader::new(
            Arc::clone(&plan.store),
            entry.path.clone(),
            (entry.file_size_bytes > 0).then_some(entry.file_size_bytes),
        );
        if let Some(counter) = &range_read_counter {
            reader = reader.with_range_read_counter(Arc::clone(counter));
        }
        let arrow_meta =
            ArrowReaderMetadata::load_async(&mut reader, ArrowReaderOptions::default()).await?;
        let parquet_meta = arrow_meta.metadata().clone();
        let file_schema = arrow_meta.schema().clone();

        let kept_row_groups = prune_row_groups(&parquet_meta, &file_schema, plan.filter.as_ref());
        if kept_row_groups.is_empty() {
            continue;
        }

        // Compute starting file-relative row offsets for each kept row group so position deletes
        // remain exact even when earlier row groups were pruned.
        let mut rg_offsets = Vec::with_capacity(parquet_meta.num_row_groups());
        let mut acc = 0u64;
        for i in 0..parquet_meta.num_row_groups() {
            rg_offsets.push(acc);
            acc = acc.saturating_add(parquet_meta.row_group(i).num_rows().max(0) as u64);
        }

        let projection_mask = if let Some(cols) = plan.columns.as_deref() {
            let mut root_indices = BTreeSet::new();
            for name in cols {
                let idx = file_schema
                    .index_of(name)
                    .map_err(|_| LakeError::InvalidInput(format!("unknown column '{name}'")))?;
                root_indices.insert(idx);
            }
            for name in &filter_cols {
                let idx = file_schema.index_of(name).map_err(|_| {
                    LakeError::InvalidInput(format!("unknown filter column '{name}'"))
                })?;
                root_indices.insert(idx);
            }
            Some(ProjectionMask::roots(
                parquet_meta.file_metadata().schema_descr(),
                root_indices,
            ))
        } else {
            None
        };

        // Read row-group by row-group when position deletes are present to maintain exact offsets;
        // reuse the already-loaded ArrowReaderMetadata footer without re-fetching it.
        if !file_deletes.is_empty() {
            for &rg_idx in &kept_row_groups {
                if signal.is_cancelled() {
                    return Err(LakeError::Cancelled);
                }
                if remaining == Some(0) {
                    return Ok(());
                }
                let mut rg_reader = StorageAsyncFileReader::new(
                    Arc::clone(&plan.store),
                    entry.path.clone(),
                    (entry.file_size_bytes > 0).then_some(entry.file_size_bytes),
                );
                if let Some(counter) = &range_read_counter {
                    rg_reader = rg_reader.with_range_read_counter(Arc::clone(counter));
                }
                let mut rg_builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
                    rg_reader,
                    arrow_meta.clone(),
                )
                .with_batch_size(plan.batch_size.max(1))
                .with_row_groups(vec![rg_idx]);
                if let Some(mask) = &projection_mask {
                    rg_builder = rg_builder.with_projection(mask.clone());
                }
                let mut row_offset = rg_offsets[rg_idx];
                let mut stream = rg_builder.build()?;
                while let Some(batch_res) = stream.next().await {
                    if signal.is_cancelled() {
                        return Err(LakeError::Cancelled);
                    }
                    let batch = batch_res?;
                    let batch_rows = batch.num_rows() as u64;
                    let after_del =
                        filter_batch_by_position_deletes(batch, row_offset, &file_deletes)?;
                    row_offset = row_offset.saturating_add(batch_rows);
                    let filtered =
                        filter_record_batch_by_scan_filter(after_del, plan.filter.as_ref())?;
                    let aligned = reorder_to_output_schema(filtered, &output_schema)?;
                    let sliced = apply_limit(aligned, &mut remaining);
                    if sliced.num_rows() > 0 && tx.send(Ok(sliced)).await.is_err() {
                        return Ok(());
                    }
                    if remaining == Some(0) {
                        return Ok(());
                    }
                }
            }
        } else {
            let mut builder =
                ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta)
                    .with_batch_size(plan.batch_size.max(1))
                    .with_row_groups(kept_row_groups);
            if let Some(mask) = projection_mask {
                builder = builder.with_projection(mask);
            }
            let mut stream = builder.build()?;
            while let Some(batch_res) = stream.next().await {
                if signal.is_cancelled() {
                    return Err(LakeError::Cancelled);
                }
                let batch = batch_res?;
                let filtered = filter_record_batch_by_scan_filter(batch, plan.filter.as_ref())?;
                let aligned = reorder_to_output_schema(filtered, &output_schema)?;
                let sliced = apply_limit(aligned, &mut remaining);
                if sliced.num_rows() > 0 && tx.send(Ok(sliced)).await.is_err() {
                    return Ok(());
                }
                if remaining == Some(0) {
                    return Ok(());
                }
            }
        }
    }

    Ok(())
}

fn reorder_to_output_schema(
    batch: RecordBatch,
    output_schema: &SchemaRef,
) -> Result<RecordBatch, LakeError> {
    if batch.schema().fields().len() == output_schema.fields().len()
        && batch
            .schema()
            .fields()
            .iter()
            .zip(output_schema.fields().iter())
            .all(|(a, b)| a.name() == b.name())
    {
        return Ok(batch);
    }
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for field in output_schema.fields() {
        let idx = batch.schema().index_of(field.name())?;
        columns.push(Arc::clone(batch.column(idx)));
    }
    RecordBatch::try_new(Arc::clone(output_schema), columns).map_err(LakeError::from)
}

fn apply_limit(batch: RecordBatch, remaining: &mut Option<usize>) -> RecordBatch {
    let Some(rem) = remaining.as_mut() else {
        return batch;
    };
    if *rem == 0 {
        return RecordBatch::new_empty(batch.schema());
    }
    if batch.num_rows() <= *rem {
        *rem -= batch.num_rows();
        batch
    } else {
        let take = *rem;
        *rem = 0;
        batch.slice(0, take)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Float64Array, Int64Array, StringArray};
    use vertebra_db::ArrowStreamSourceExt;
    use vertebra_storage::store::BackendConfig;

    use super::*;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("score", DataType::Float64, true),
            Field::new("tag", DataType::Utf8, true),
        ]))
    }

    fn make_batch(schema: &SchemaRef, start: i64, count: i64, tag: &str) -> RecordBatch {
        let ids: Vec<i64> = (start..start + count).collect();
        let scores: Vec<Option<f64>> = ids.iter().map(|&v| Some(v as f64 * 1.5)).collect();
        let tags: Vec<Option<&str>> = (0..count).map(|_| Some(tag)).collect();
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Float64Array::from(scores)),
                Arc::new(StringArray::from(tags)),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn parquet_roundtrip_column_stats_projection_and_row_group_pruning() {
        let tmp = tempfile::tempdir().unwrap();
        let stores = [
            Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap()),
            Arc::new(
                ObjectStoreEngine::new(BackendConfig::Local {
                    root: tmp.path().to_string_lossy().into_owned(),
                })
                .unwrap(),
            ),
        ];

        for store in stores {
            let schema = test_schema();
            // Write 3 row groups: [0..10), [100..110), [200..210).
            let b1 = make_batch(&schema, 0, 10, "a");
            let b2 = make_batch(&schema, 100, 10, "b");
            let b3 = make_batch(&schema, 200, 10, "c");
            let opts = ParquetWriteOptions {
                max_row_group_size: 10,
                ..Default::default()
            };
            let written = write_parquet_to_storage(
                &store,
                "table/rg-test.parquet",
                &schema,
                &[b1, b2, b3],
                &opts,
            )
            .await
            .unwrap();

            assert_eq!(written.record_count, 30);
            assert!(written.file_size_bytes > 0);
            assert_eq!(written.column_stats.len(), 3);
            assert_eq!(
                written.column_stats[0].lower_bound,
                Some(ScalarValue::Int64(0))
            );
            assert_eq!(
                written.column_stats[0].upper_bound,
                Some(ScalarValue::Int64(209))
            );
            assert_eq!(written.column_stats[0].null_count, Some(0));

            // Inspect Parquet metadata and verify row-group pruning keeps only RG 1.
            let mut reader = StorageAsyncFileReader::new(
                Arc::clone(&store),
                written.path.clone(),
                Some(written.file_size_bytes),
            );
            let meta = reader.get_metadata(None).await.unwrap();
            assert_eq!(meta.num_row_groups(), 3);
            let pred = ScanFilter::Ge {
                column: "id".to_string(),
                value: ScalarValue::Int64(100),
            }
            .and(ScanFilter::Le {
                column: "id".to_string(),
                value: ScalarValue::Int64(109),
            });
            assert_eq!(prune_row_groups(&meta, &schema, Some(&pred)), vec![1]);

            // Compare range-read counts: full scan vs pruned single-RG scan.
            let entry = DataFileEntry {
                path: written.path.clone(),
                file_size_bytes: written.file_size_bytes,
                record_count: written.record_count,
                partition_values: HashMap::new(),
                column_stats: written.column_stats.clone(),
                delete_files: Vec::new(),
            };

            let full_counter = Arc::new(AtomicU64::new(0));
            let mut full_stream = ParquetScanStream::from_plan_with_counter(
                ScanPlan {
                    store: Arc::clone(&store),
                    schema: Arc::clone(&schema),
                    files: vec![entry.clone()],
                    inlined_batches: Vec::new(),
                    columns: Some(vec!["tag".to_string(), "id".to_string()]),
                    filter: None,
                    batch_size: 4,
                    limit: None,
                },
                None,
                Some(Arc::clone(&full_counter)),
            )
            .unwrap();
            let mut full_rows = 0usize;
            while let Some(res) = full_stream.next_batch().await {
                let b = res.unwrap();
                assert_eq!(b.schema().field(0).name(), "tag");
                assert_eq!(b.schema().field(1).name(), "id");
                full_rows += b.num_rows();
            }
            assert_eq!(full_rows, 30);

            let pruned_counter = Arc::new(AtomicU64::new(0));
            let mut pruned_stream = ParquetScanStream::from_plan_with_counter(
                ScanPlan {
                    store: Arc::clone(&store),
                    schema: Arc::clone(&schema),
                    files: vec![entry],
                    inlined_batches: Vec::new(),
                    columns: Some(vec!["id".to_string()]),
                    filter: Some(pred),
                    batch_size: 4,
                    limit: None,
                },
                None,
                Some(Arc::clone(&pruned_counter)),
            )
            .unwrap();
            let mut pruned_ids = Vec::new();
            while let Some(res) = pruned_stream.next_batch().await {
                let b = res.unwrap();
                let col = b.column(0).as_primitive::<Int64Type>();
                for i in 0..col.len() {
                    pruned_ids.push(col.value(i));
                }
            }
            assert_eq!(pruned_ids, (100..110).collect::<Vec<i64>>());
            assert!(
                pruned_counter.load(AtomicOrdering::Relaxed)
                    <= full_counter.load(AtomicOrdering::Relaxed),
                "pruned scan should not perform more range reads than full scan"
            );
        }
    }

    #[tokio::test]
    async fn nan_float_stats_never_prune_and_empty_schema_rejected() {
        let store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
        let empty = Arc::new(Schema::empty());
        assert!(matches!(
            write_parquet_to_storage(
                &store,
                "x.parquet",
                &empty,
                &[],
                &ParquetWriteOptions::default()
            )
            .await,
            Err(LakeError::InvalidInput(_))
        ));

        let nan_stats = vec![ColumnStats {
            field_id: 1,
            column_name: "score".to_string(),
            value_count: Some(3),
            null_count: Some(0),
            nan_count: Some(1),
            lower_bound: Some(ScalarValue::Float64(1.0)),
            upper_bound: Some(ScalarValue::Float64(5.0)),
            column_size_bytes: 64,
        }];
        assert!(stats_may_match(
            &nan_stats,
            &ScanFilter::Gt {
                column: "score".to_string(),
                value: ScalarValue::Float64(100.0),
            }
        ));

        // Inverted bounds and missing null/value counts must stay strictly conservative.
        let inverted = vec![ColumnStats {
            field_id: 1,
            column_name: "id".to_string(),
            value_count: None,
            null_count: None,
            nan_count: Some(0),
            lower_bound: Some(ScalarValue::Int64(100)),
            upper_bound: Some(ScalarValue::Int64(10)),
            column_size_bytes: 64,
        }];
        assert!(stats_may_match(
            &inverted,
            &ScanFilter::Eq {
                column: "id".to_string(),
                value: ScalarValue::Int64(50),
            }
        ));
        assert!(stats_may_match(
            &inverted,
            &ScanFilter::IsNull {
                column: "id".to_string(),
            }
        ));
        assert!(stats_may_match(
            &inverted,
            &ScanFilter::IsNotNull {
                column: "id".to_string(),
            }
        ));

        // Position-delete path matching must never allow bare suffix collisions like 1.parquet vs 21.parquet.
        assert!(!delete_paths_match("db/t/data/21.parquet", "1.parquet"));
        assert!(delete_paths_match(
            "memory://wh/db/t/data/1.parquet",
            "db/t/data/1.parquet"
        ));
        let mut del_map = HashMap::new();
        del_map.insert(
            normalize_delete_path("file:///wh/db/t/data/1.parquet"),
            BTreeSet::from([0_u64]),
        );
        del_map.insert(
            normalize_delete_path("db/t/data/1.parquet"),
            BTreeSet::from([2_u64]),
        );
        del_map.insert(normalize_delete_path("1.parquet"), BTreeSet::from([4_u64]));
        assert_eq!(
            collect_delete_positions(&del_map, "db/t/data/1.parquet"),
            BTreeSet::from([0_u64, 2, 4])
        );
        assert!(collect_delete_positions(&del_map, "db/t/data/21.parquet").is_empty());

        // Zero-row write succeeds cleanly with valid Parquet metadata.
        let schema = test_schema();
        let zero = write_parquet_to_storage(
            &store,
            "zero.parquet",
            &schema,
            &[],
            &ParquetWriteOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(zero.record_count, 0);
        assert!(zero.file_size_bytes > 0);
    }

    #[test]
    fn kleene_three_valued_null_filter_consistency() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![
                Some(1),
                Some(5),
                Some(10),
                None,
            ]))],
        )
        .unwrap();

        let eval_vals = |filter: ScanFilter| -> Vec<Option<i64>> {
            let out = filter_record_batch_by_scan_filter(batch.clone(), Some(&filter)).unwrap();
            let col = out.column(0).as_primitive::<Int64Type>();
            (0..col.len())
                .map(|i| (!col.is_null(i)).then(|| col.value(i)))
                .collect()
        };

        // NOT (v < 5) excludes NULL (Kleene: NOT NULL == NULL, not TRUE), matching stats_may_match.
        assert_eq!(
            eval_vals(ScanFilter::Not(Box::new(ScanFilter::Lt {
                column: "v".to_string(),
                value: ScalarValue::Int64(5),
            }))),
            vec![Some(5), Some(10)]
        );
        // NOT (v = 5) excludes NULL as well.
        assert_eq!(
            eval_vals(ScanFilter::Not(Box::new(ScanFilter::Eq {
                column: "v".to_string(),
                value: ScalarValue::Int64(5),
            }))),
            vec![Some(1), Some(10)]
        );
        // NOT (v IN (5)) excludes NULL as well.
        assert_eq!(
            eval_vals(ScanFilter::Not(Box::new(ScanFilter::In {
                column: "v".to_string(),
                values: vec![ScalarValue::Int64(5)],
            }))),
            vec![Some(1), Some(10)]
        );
        // NOT (v IS NULL) matches all non-null rows.
        assert_eq!(
            eval_vals(ScanFilter::Not(Box::new(ScanFilter::IsNull {
                column: "v".to_string(),
            }))),
            vec![Some(1), Some(5), Some(10)]
        );
        // (v IS NULL) OR (v = 5) matches both NULL and 5 via Kleene OR(TRUE, NULL) = TRUE.
        assert_eq!(
            eval_vals(ScanFilter::Or(
                Box::new(ScanFilter::IsNull {
                    column: "v".to_string(),
                }),
                Box::new(ScanFilter::Eq {
                    column: "v".to_string(),
                    value: ScalarValue::Int64(5),
                }),
            )),
            vec![Some(5), None]
        );
        // Verify stats_may_match agrees on an all-null row group for Not(Lt(5)).
        let all_null_stats = vec![ColumnStats {
            field_id: 1,
            column_name: "v".to_string(),
            value_count: Some(4),
            null_count: Some(4),
            nan_count: None,
            lower_bound: None,
            upper_bound: None,
            column_size_bytes: 0,
        }];
        assert!(!stats_may_match(
            &all_null_stats,
            &ScanFilter::Not(Box::new(ScanFilter::Lt {
                column: "v".to_string(),
                value: ScalarValue::Int64(5),
            }))
        ));
    }

    #[tokio::test]
    async fn scan_stream_honors_cancel_handle() {
        let store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
        let schema = test_schema();
        let batch = make_batch(&schema, 0, 50, "x");
        let written = write_parquet_to_storage(
            &store,
            "cancel.parquet",
            &schema,
            &[batch],
            &ParquetWriteOptions::default(),
        )
        .await
        .unwrap();
        let mut stream = ParquetScanStream::from_plan(
            ScanPlan {
                store,
                schema,
                files: vec![DataFileEntry {
                    path: written.path,
                    file_size_bytes: written.file_size_bytes,
                    record_count: written.record_count,
                    partition_values: HashMap::new(),
                    column_stats: written.column_stats,
                    delete_files: Vec::new(),
                }],
                inlined_batches: Vec::new(),
                columns: None,
                filter: None,
                batch_size: 2,
                limit: None,
            },
            None,
        )
        .unwrap();
        stream.cancel_handle().unwrap().cancel().await.unwrap();
        let err = stream.next_batch().await.unwrap().unwrap_err();
        assert!(matches!(err, TransportError::Cancelled));
    }
}
