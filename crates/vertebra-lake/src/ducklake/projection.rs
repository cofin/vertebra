//! Zero-data-copy bidirectional metadata-only snapshot projection between Apache Iceberg and DuckLake.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};

use arrow_schema::{DataType, Schema};
use serde::{Deserialize, Serialize};

use crate::catalog::{
    LakeCatalog, LakeTable, TableIdentifier, TableSnapshot, join_location_uri, normalize_object_key,
};
use crate::ducklake::catalog::DuckLakeCatalog;
use crate::ducklake::table::DuckLakeTable;
use crate::error::LakeError;
use crate::iceberg::manifest::{DataFileContent, IcebergDataFile, encode_iceberg_single_value};
use crate::iceberg::metadata::{IcebergPartitionSpec, IcebergSchema, iceberg_schema_to_arrow};
use crate::iceberg::pruning::data_file_to_column_stats;
use crate::iceberg::rest::IcebergRestCatalog;
use crate::iceberg::storage_catalog::IcebergStorageCatalog;
use crate::iceberg::table::IcebergTable;
use crate::parquet_io::{ColumnStats, delete_paths_match, load_position_deletes};
use crate::partition::apply_partition_transform;
use crate::scan::ScalarValue;

/// Summary of a metadata-only Iceberg <-> DuckLake snapshot projection (`bytes_copied == 0`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionResult {
    pub target_snapshot: TableSnapshot,
    pub referenced_data_files: usize,
    pub referenced_delete_files: usize,
    pub bytes_copied: u64,
}

fn schemas_compatible(source: &Schema, target: &Schema) -> bool {
    if source.fields().len() != target.fields().len() {
        return false;
    }
    source
        .fields()
        .iter()
        .zip(target.fields().iter())
        .all(|(s, t)| {
            s.name() == t.name()
                && (s.data_type() == t.data_type()
                    || matches!(
                        (s.data_type(), t.data_type()),
                        (DataType::Utf8, DataType::LargeUtf8)
                            | (DataType::LargeUtf8, DataType::Utf8)
                            | (DataType::Binary, DataType::LargeBinary)
                            | (DataType::LargeBinary, DataType::Binary)
                    ))
        })
}

/// Project an Apache Iceberg table snapshot into a DuckLake catalog by rewriting only catalog
/// metadata and pointing DuckLake at the exact same Parquet data and position-delete files.
pub async fn project_iceberg_to_ducklake(
    iceberg_table: &IcebergTable,
    ducklake_catalog: &DuckLakeCatalog,
    target: &TableIdentifier,
    snapshot_id: Option<i64>,
) -> Result<ProjectionResult, LakeError> {
    let (meta, snap_opt, data_files, delete_files) =
        iceberg_table.read_snapshot_files(snapshot_id).await?;
    let active_schema = match &snap_opt {
        Some(snap) => meta.schema_for_snapshot(snap)?,
        None => meta.current_schema()?,
    };
    let arrow_schema = iceberg_schema_to_arrow(active_schema)?;

    let dl_table = match ducklake_catalog.load_ducklake_table(target).await {
        Ok(existing) => {
            if !schemas_compatible(&arrow_schema, &existing.schema()) {
                return Err(LakeError::InvalidSchema(format!(
                    "existing DuckLake target table '{target}' schema is incompatible with source Iceberg snapshot"
                )));
            }
            existing
        }
        Err(LakeError::NotFound(_)) => {
            if !target.namespace.is_empty() {
                match ducklake_catalog
                    .create_namespace(&target.namespace, HashMap::new())
                    .await
                {
                    Ok(()) | Err(LakeError::Conflict(_)) => {}
                    Err(err) => return Err(err),
                }
            }
            ducklake_catalog
                .create_ducklake_table(target, arrow_schema)
                .await?
        }
        Err(err) => return Err(err),
    };

    let mut dl_data = Vec::with_capacity(data_files.len());
    let mut data_meta_for_deletes: Vec<(i64, String, String)> =
        Vec::with_capacity(data_files.len());
    for (data_seq, df) in &data_files {
        let key = normalize_object_key(iceberg_table.store_root_uri(), &df.file_path)?;
        let stats = data_file_to_column_stats(df, active_schema);
        data_meta_for_deletes.push((*data_seq, df.file_path.clone(), key.clone()));
        dl_data.push((
            key,
            df.record_count.max(0) as u64,
            df.file_size_in_bytes.max(0) as u64,
            stats,
        ));
    }

    let mut dl_deletes = Vec::with_capacity(delete_files.len());
    for (del_seq, del) in &delete_files {
        let key = normalize_object_key(iceberg_table.store_root_uri(), &del.file_path)?;
        let delete_targets =
            load_position_deletes(iceberg_table.store(), std::slice::from_ref(&key)).await?;
        let mut matched_indices = Vec::new();
        for (idx, (data_seq, orig_uri, data_key)) in data_meta_for_deletes.iter().enumerate() {
            if *del_seq < *data_seq {
                continue;
            }
            let path_matches = delete_targets.keys().any(|target_fp| {
                delete_paths_match(target_fp, orig_uri) || delete_paths_match(target_fp, data_key)
            });
            if path_matches {
                matched_indices.push(idx);
            }
        }
        if !matched_indices.is_empty() {
            dl_deletes.push((
                key,
                del.record_count.max(0) as u64,
                del.file_size_in_bytes.max(0) as u64,
                matched_indices,
            ));
        }
    }

    let referenced_data_files = dl_data.len();
    let referenced_delete_files = dl_deletes.len();
    let target_snapshot = dl_table
        .register_external_files(dl_data, dl_deletes, true)
        .await?;

    Ok(ProjectionResult {
        target_snapshot,
        referenced_data_files,
        referenced_delete_files,
        bytes_copied: 0,
    })
}

fn infer_partition_values_from_stats(
    spec: &IcebergPartitionSpec,
    schema: &IcebergSchema,
    column_stats: &[ColumnStats],
) -> Result<HashMap<String, Option<ScalarValue>>, LakeError> {
    let mut out = HashMap::new();
    if spec.fields.is_empty() {
        return Ok(out);
    }
    let parsed_spec = spec.to_partition_spec()?;
    for pf in &parsed_spec.fields {
        let Some(src_field) = schema.field_by_id(pf.source_id) else {
            out.insert(pf.name.clone(), None);
            continue;
        };
        let stat = column_stats
            .iter()
            .find(|s| s.column_name == src_field.name);
        let transformed = match stat {
            Some(st) => match (&st.lower_bound, &st.upper_bound) {
                (Some(lo), Some(hi)) => {
                    let t_lo = apply_partition_transform(Some(lo), &pf.transform)?;
                    let t_hi = apply_partition_transform(Some(hi), &pf.transform)?;
                    match (&t_lo, &t_hi) {
                        (Some(a), Some(b))
                            if a.partial_cmp_compatible(b) == Some(Ordering::Equal) =>
                        {
                            t_lo
                        }
                        (None, None) => None,
                        _ => {
                            return Err(LakeError::Unsupported(format!(
                                "cannot project unpartitioned DuckLake file spanning multiple values for Iceberg partition field '{}'",
                                pf.name
                            )));
                        }
                    }
                }
                _ => None,
            },
            None => None,
        };
        out.insert(pf.name.clone(), transformed);
    }
    Ok(out)
}

fn format_projected_iceberg_uri(store_root_uri: &str, relative_key: &str) -> String {
    let root = store_root_uri.trim();
    if root.contains("://") {
        let base = if let Ok(parsed) = url::Url::parse(root) {
            if parsed.scheme() == "file" || parsed.scheme() == "local" {
                root.trim_end_matches('/').to_string()
            } else {
                let prefix = parsed.path().trim_matches('/');
                if !prefix.is_empty()
                    && let Some(stripped) = root
                        .trim_end_matches('/')
                        .strip_suffix(&format!("/{prefix}"))
                {
                    stripped.to_string()
                } else {
                    root.trim_end_matches('/').to_string()
                }
            }
        } else {
            root.trim_end_matches('/').to_string()
        };
        join_location_uri(&base, relative_key)
    } else {
        relative_key.to_string()
    }
}

/// Project a DuckLake table snapshot into an Apache Iceberg catalog by writing only Iceberg
/// metadata (manifest, manifest list, table metadata JSON) referencing the exact same Parquet data
/// and position-delete files with zero data-file byte copies.
///
/// Fails closed with [`LakeError::Unsupported`] if the target snapshot has un-flushed inlined
/// DuckLake rows unless `flush_inlined == true`.
pub async fn project_ducklake_to_iceberg(
    ducklake_table: &DuckLakeTable,
    iceberg_catalog: &dyn LakeCatalog,
    target: &TableIdentifier,
    snapshot_id: Option<i64>,
    flush_inlined: bool,
) -> Result<ProjectionResult, LakeError> {
    let is_iceberg_catalog = iceberg_catalog.as_any().is::<IcebergStorageCatalog>()
        || iceberg_catalog.as_any().is::<IcebergRestCatalog>();
    if !is_iceberg_catalog {
        return Err(LakeError::InvalidInput(
            "project_ducklake_to_iceberg target catalog must be an Iceberg catalog".to_string(),
        ));
    }

    let (_snap_id, mut data_files, mut delete_files, inlined_count) = ducklake_table
        .list_active_snapshot_files(snapshot_id)
        .await?;

    if inlined_count > 0 {
        if !flush_inlined {
            return Err(LakeError::Unsupported(
                "flush inlined DuckLake rows before projecting to Iceberg or pass flush_inlined=true"
                    .to_string(),
            ));
        }
        if snapshot_id.is_some() {
            return Err(LakeError::Unsupported(
                "cannot flush inlined rows for a historical snapshot_id; omit snapshot_id to flush current snapshot"
                    .to_string(),
            ));
        }
        let _ = ducklake_table.flush_inlined_data().await?;
        let (_, refreshed_data, refreshed_deletes, remaining_inlined) =
            ducklake_table.list_active_snapshot_files(None).await?;
        if remaining_inlined > 0 {
            return Err(LakeError::Unsupported(
                "inlined DuckLake rows remain after flush".to_string(),
            ));
        }
        data_files = refreshed_data;
        delete_files = refreshed_deletes;
    }

    let arrow_schema = ducklake_table.schema();
    let mut created_target = false;
    let target_table_dyn = match iceberg_catalog.load_table(target).await {
        Ok(existing) => {
            if !schemas_compatible(&arrow_schema, &existing.schema()) {
                return Err(LakeError::InvalidSchema(format!(
                    "existing Iceberg target table '{target}' schema is incompatible with source DuckLake table"
                )));
            }
            existing
        }
        Err(LakeError::NotFound(_)) => {
            created_target = true;
            iceberg_catalog
                .create_table(target, arrow_schema, None, HashMap::new())
                .await?
        }
        Err(err) => return Err(err),
    };
    let iceberg_table = target_table_dyn
        .as_any()
        .downcast_ref::<IcebergTable>()
        .ok_or_else(|| {
            LakeError::InvalidInput(
                "project_ducklake_to_iceberg target catalog must return an IcebergTable"
                    .to_string(),
            )
        })?;

    let target_meta = iceberg_table.metadata();
    let target_iceberg_schema = target_meta.current_schema()?;
    let target_spec = target_meta.default_partition_spec();
    let store_root_uri = iceberg_table.store_root_uri();

    let build_files = || -> Result<(Vec<IcebergDataFile>, Vec<IcebergDataFile>), LakeError> {
        let mut ib_data_files = Vec::with_capacity(data_files.len());
        for df in &data_files {
            let key = ducklake_table.resolve_object_key(&df.path, df.path_is_relative)?;
            let file_uri = format_projected_iceberg_uri(store_root_uri, &key);
            let _ = normalize_object_key(store_root_uri, &file_uri)?;
            let partition = infer_partition_values_from_stats(
                &target_spec,
                target_iceberg_schema,
                &df.column_stats,
            )?;
            let mut column_sizes = HashMap::new();
            let mut value_counts = HashMap::new();
            let mut null_value_counts = HashMap::new();
            let mut nan_value_counts = HashMap::new();
            let mut lower_bounds = HashMap::new();
            let mut upper_bounds = HashMap::new();
            for st in &df.column_stats {
                let fid = target_iceberg_schema
                    .field_by_name(&st.column_name)
                    .map_or(st.field_id, |f| f.id);
                column_sizes.insert(fid, st.column_size_bytes as i64);
                if let Some(vc) = st.value_count {
                    value_counts.insert(fid, vc as i64);
                }
                if let Some(nc) = st.null_count {
                    null_value_counts.insert(fid, nc as i64);
                }
                if let Some(nan) = st.nan_count {
                    nan_value_counts.insert(fid, nan as i64);
                }
                if let Some(lo) = &st.lower_bound {
                    lower_bounds.insert(fid, encode_iceberg_single_value(lo));
                }
                if let Some(hi) = &st.upper_bound {
                    upper_bounds.insert(fid, encode_iceberg_single_value(hi));
                }
            }
            ib_data_files.push(IcebergDataFile {
                content: DataFileContent::Data,
                file_path: file_uri,
                file_format: "PARQUET".to_string(),
                partition,
                record_count: df.record_count as i64,
                file_size_in_bytes: df.file_size_bytes as i64,
                column_sizes,
                value_counts,
                null_value_counts,
                nan_value_counts,
                lower_bounds,
                upper_bounds,
                equality_ids: Vec::new(),
                sort_order_id: None,
            });
        }

        let mut seen_deletes = BTreeSet::new();
        let mut ib_delete_files = Vec::new();
        for del in &delete_files {
            let key = ducklake_table.resolve_object_key(&del.path, del.path_is_relative)?;
            if seen_deletes.insert(key.clone()) {
                let del_uri = format_projected_iceberg_uri(store_root_uri, &key);
                let _ = normalize_object_key(store_root_uri, &del_uri)?;
                ib_delete_files.push(IcebergDataFile {
                    content: DataFileContent::PositionDeletes,
                    file_path: del_uri,
                    file_format: "PARQUET".to_string(),
                    partition: HashMap::new(),
                    record_count: del.delete_count as i64,
                    file_size_in_bytes: del.file_size_bytes as i64,
                    column_sizes: HashMap::new(),
                    value_counts: HashMap::new(),
                    null_value_counts: HashMap::new(),
                    nan_value_counts: HashMap::new(),
                    lower_bounds: HashMap::new(),
                    upper_bounds: HashMap::new(),
                    equality_ids: Vec::new(),
                    sort_order_id: None,
                });
            }
        }
        Ok((ib_data_files, ib_delete_files))
    };

    let (ib_data_files, ib_delete_files) = match build_files() {
        Ok(files) => files,
        Err(err) => {
            if created_target {
                let _ = iceberg_catalog.drop_table(target).await;
            }
            return Err(err);
        }
    };

    let referenced_data_files = ib_data_files.len();
    let referenced_delete_files = ib_delete_files.len();
    let target_snapshot = match iceberg_table
        .commit_existing_files(ib_data_files, ib_delete_files, "overwrite")
        .await
    {
        Ok(snap) => snap,
        Err(err) => {
            if created_target {
                let _ = iceberg_catalog.drop_table(target).await;
            }
            return Err(err);
        }
    };

    Ok(ProjectionResult {
        target_snapshot,
        referenced_data_files,
        referenced_delete_files,
        bytes_copied: 0,
    })
}
