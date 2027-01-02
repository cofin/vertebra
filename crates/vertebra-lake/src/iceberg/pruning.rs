//! Two-level Iceberg manifest-list and manifest pruning plus v2 position-delete filtering.

use std::collections::BTreeSet;

use arrow_array::RecordBatch;
use arrow_schema::DataType;

use crate::error::LakeError;
use crate::iceberg::manifest::{
    DataFileContent, IcebergDataFile, ManifestEntry, ManifestListEntry, ManifestStatus,
    decode_iceberg_single_value_for_field,
};
use crate::iceberg::metadata::{
    IcebergPartitionSpec, IcebergSchema, IcebergType, iceberg_type_to_arrow,
};
use crate::parquet_io::{ColumnStats, filter_batch_by_position_deletes, stats_may_match};
use crate::scan::ScanFilter;

/// Prune manifest-list entries using per-partition-field summaries (`partitions`).
///
/// Delete manifests (`content == 1`) are never pruned at the manifest-list level.
#[must_use]
pub fn prune_manifest_list<'a>(
    entries: &'a [ManifestListEntry],
    spec: &IcebergPartitionSpec,
    schema: &IcebergSchema,
    filter: Option<&ScanFilter>,
) -> Vec<&'a ManifestListEntry> {
    let Some(pred) = filter else {
        return entries.iter().collect();
    };
    entries
        .iter()
        .filter(|entry| {
            if entry.content != 0 || entry.partitions.is_empty() {
                return true;
            }
            if entry.partition_spec_id != spec.spec_id {
                return true;
            }
            let mut part_stats = Vec::new();
            for (pf, summary) in spec.fields.iter().zip(entry.partitions.iter()) {
                // Only prune on direct identity partition fields; non-identity transforms stay conservative.
                if !pf.transform.eq_ignore_ascii_case("identity") {
                    continue;
                }
                let Some(src_field) = schema.field_by_id(pf.source_id) else {
                    continue;
                };
                let Ok((arrow_dt, _)) = iceberg_type_to_arrow(&src_field.field_type) else {
                    continue;
                };
                let is_uuid = matches!(
                    &src_field.field_type,
                    IcebergType::Primitive(p) if p.eq_ignore_ascii_case("uuid")
                );
                let is_float = matches!(arrow_dt, DataType::Float32 | DataType::Float64);
                let lower = if is_float && summary.contains_nan != Some(false) {
                    None
                } else {
                    summary.lower_bound.as_deref().and_then(|b| {
                        decode_iceberg_single_value_for_field(b, &arrow_dt, is_uuid).ok()
                    })
                };
                let upper = if is_float && summary.contains_nan != Some(false) {
                    None
                } else {
                    summary.upper_bound.as_deref().and_then(|b| {
                        decode_iceberg_single_value_for_field(b, &arrow_dt, is_uuid).ok()
                    })
                };
                let null_count = if summary.contains_null { None } else { Some(0) };
                let nan_count = match summary.contains_nan {
                    Some(true) => Some(1),
                    Some(false) => Some(0),
                    None => None,
                };
                part_stats.push(ColumnStats {
                    field_id: src_field.id,
                    column_name: src_field.name.clone(),
                    value_count: None,
                    null_count,
                    nan_count,
                    lower_bound: lower,
                    upper_bound: upper,
                    column_size_bytes: 0,
                });
            }
            if part_stats.is_empty() {
                return true;
            }
            stats_may_match(&part_stats, pred)
        })
        .collect()
}

/// Decode Iceberg manifest data-file metrics into format-neutral [`ColumnStats`].
#[must_use]
pub fn data_file_to_column_stats(df: &IcebergDataFile, schema: &IcebergSchema) -> Vec<ColumnStats> {
    let mut stats = Vec::with_capacity(schema.fields.len());
    for field in &schema.fields {
        let Ok((arrow_dt, _)) = iceberg_type_to_arrow(&field.field_type) else {
            continue;
        };
        let is_uuid = matches!(
            &field.field_type,
            IcebergType::Primitive(p) if p.eq_ignore_ascii_case("uuid")
        );
        let value_count = df
            .value_counts
            .get(&field.id)
            .copied()
            .filter(|&v| v >= 0)
            .map(|v| v as u64);
        let null_count = df
            .null_value_counts
            .get(&field.id)
            .copied()
            .filter(|&v| v >= 0)
            .map(|v| v as u64);
        let nan_count = df
            .nan_value_counts
            .get(&field.id)
            .copied()
            .filter(|&v| v >= 0)
            .map(|v| v as u64);
        let lower_bound = df
            .lower_bounds
            .get(&field.id)
            .and_then(|b| decode_iceberg_single_value_for_field(b, &arrow_dt, is_uuid).ok());
        let upper_bound = df
            .upper_bounds
            .get(&field.id)
            .and_then(|b| decode_iceberg_single_value_for_field(b, &arrow_dt, is_uuid).ok());
        let column_size_bytes = df.column_sizes.get(&field.id).copied().unwrap_or(0).max(0) as u64;
        stats.push(ColumnStats {
            field_id: field.id,
            column_name: field.name.clone(),
            value_count,
            null_count,
            nan_count,
            lower_bound,
            upper_bound,
            column_size_bytes,
        });
    }
    stats
}

/// Prune manifest entries using Iceberg per-column metrics (`lower_bounds`, `upper_bounds`,
/// `null_value_counts`, `nan_value_counts`), always dropping `ManifestStatus::Deleted` entries.
#[must_use]
pub fn prune_manifest_entries<'a>(
    entries: &'a [ManifestEntry],
    schema: &IcebergSchema,
    filter: Option<&ScanFilter>,
) -> Vec<&'a ManifestEntry> {
    entries
        .iter()
        .filter(|entry| {
            if entry.status == ManifestStatus::Deleted {
                return false;
            }
            if entry.data_file.content != DataFileContent::Data {
                return true;
            }
            let Some(pred) = filter else {
                return true;
            };
            let stats = data_file_to_column_stats(&entry.data_file, schema);
            stats_may_match(&stats, pred)
        })
        .collect()
}

/// Remove rows matching v2 position-delete indices for `file_path` starting at `row_offset`.
pub fn apply_position_deletes(
    batch: RecordBatch,
    _file_path: &str,
    row_offset: u64,
    delete_positions: &BTreeSet<u64>,
) -> Result<RecordBatch, LakeError> {
    filter_batch_by_position_deletes(batch, row_offset, delete_positions)
}
