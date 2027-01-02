//! [`IcebergTable`] implementing [`LakeTable`] with two-level pruning, time travel, and atomic append.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, RwLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimestampMicrosecondType,
};
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use arrow_select::filter::filter_record_batch;
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Mutex as AsyncMutex;
use vertebra_storage::store::ObjectStoreEngine;

use crate::catalog::{DataFileEntry, LakeTable, TableIdentifier, TableSnapshot};
use crate::error::LakeError;
use crate::iceberg::manifest::{
    DataFileContent, FieldSummary, IcebergDataFile, ManifestEntry, ManifestListEntry,
    ManifestStatus, encode_iceberg_single_value, read_manifest, read_manifest_list, write_manifest,
    write_manifest_list,
};
use crate::iceberg::metadata::{
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergTableMetadata, SnapshotLogEntry,
    SnapshotRef, iceberg_schema_to_arrow, join_location_uri, normalize_object_key,
};
use crate::iceberg::pruning::{
    data_file_to_column_stats, prune_manifest_entries, prune_manifest_list,
};
use crate::parquet_io::{ParquetWriteOptions, WrittenDataFile, write_parquet_to_storage};
use crate::partition::apply_partition_transform;
use crate::scan::{ScalarValue, ScanPlan, ScanRequest};

/// Internal commit hook implemented by [`super::storage_catalog::IcebergStorageCatalog`] and
/// [`super::rest::IcebergRestCatalog`].
#[async_trait]
pub trait IcebergCommitter: Send + Sync {
    async fn commit_snapshot(
        &self,
        expected_parent_snapshot_id: Option<i64>,
        new_snapshot: IcebergSnapshot,
        updated_metadata: IcebergTableMetadata,
    ) -> Result<IcebergTableMetadata, LakeError>;
}

/// Apache Iceberg v1/v2 table handle implementing [`LakeTable`].
pub struct IcebergTable {
    identifier: TableIdentifier,
    metadata: RwLock<IcebergTableMetadata>,
    schema: RwLock<SchemaRef>,
    store: Arc<ObjectStoreEngine>,
    store_root_uri: String,
    committer: Arc<dyn IcebergCommitter>,
    commit_lock: AsyncMutex<()>,
}

impl IcebergTable {
    /// Construct an [`IcebergTable`] from validated metadata, storage engine, and committer.
    pub fn new(
        identifier: TableIdentifier,
        metadata: IcebergTableMetadata,
        store: Arc<ObjectStoreEngine>,
        committer: Arc<dyn IcebergCommitter>,
    ) -> Result<Self, LakeError> {
        let store_root = metadata.location.clone();
        Self::new_with_store_root(identifier, metadata, store, store_root, committer)
    }

    /// Construct an [`IcebergTable`] with an explicit storage-root URI used for `ObjectStoreEngine`
    /// key resolution (for example, the warehouse URI for `file://` object-store catalogs).
    pub fn new_with_store_root(
        identifier: TableIdentifier,
        metadata: IcebergTableMetadata,
        store: Arc<ObjectStoreEngine>,
        store_root_uri: String,
        committer: Arc<dyn IcebergCommitter>,
    ) -> Result<Self, LakeError> {
        metadata.validate()?;
        let arrow_schema = iceberg_schema_to_arrow(metadata.current_schema()?)?;
        Ok(Self {
            identifier,
            metadata: RwLock::new(metadata),
            schema: RwLock::new(arrow_schema),
            store,
            store_root_uri,
            committer,
            commit_lock: AsyncMutex::new(()),
        })
    }

    /// Return the storage-root URI corresponding to [`Self::store`].
    #[must_use]
    pub fn store_root_uri(&self) -> &str {
        &self.store_root_uri
    }

    /// Return a cloned snapshot of the current [`IcebergTableMetadata`].
    #[must_use]
    pub fn metadata(&self) -> IcebergTableMetadata {
        self.metadata
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Return the [`ObjectStoreEngine`] backing this table's data and metadata files.
    #[must_use]
    pub fn store(&self) -> &Arc<ObjectStoreEngine> {
        &self.store
    }

    /// Resolve a snapshot from `metadata` matching `snapshot_id` or `as_of_timestamp_ms`.
    pub fn resolve_snapshot(
        metadata: &IcebergTableMetadata,
        snapshot_id: Option<i64>,
        as_of_timestamp_ms: Option<i64>,
    ) -> Result<Option<IcebergSnapshot>, LakeError> {
        if snapshot_id.is_some() && as_of_timestamp_ms.is_some() {
            return Err(LakeError::InvalidInput(
                "cannot specify both snapshot_id and as_of_timestamp_ms".to_string(),
            ));
        }
        if let Some(sid) = snapshot_id {
            let found = metadata
                .snapshots
                .iter()
                .find(|s| s.snapshot_id == sid)
                .cloned()
                .ok_or_else(|| LakeError::NotFound(format!("Iceberg snapshot {sid} not found")))?;
            return Ok(Some(found));
        }
        if let Some(ts) = as_of_timestamp_ms {
            let found = metadata
                .snapshots
                .iter()
                .filter(|s| s.timestamp_ms <= ts)
                .max_by_key(|s| (s.timestamp_ms, s.snapshot_id))
                .cloned()
                .ok_or_else(|| {
                    LakeError::NotFound(format!(
                        "no Iceberg snapshot found at or before timestamp {ts} ms"
                    ))
                })?;
            return Ok(Some(found));
        }
        let Some(cur_id) = metadata.current_snapshot_id else {
            return Ok(None);
        };
        let found = metadata
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == cur_id)
            .cloned()
            .ok_or_else(|| {
                LakeError::NotFound(format!(
                    "current Iceberg snapshot {cur_id} missing from metadata"
                ))
            })?;
        Ok(Some(found))
    }

    /// Load all live data and position-delete [`IcebergDataFile`] records (paired with their
    /// effective Iceberg sequence numbers) for `snapshot_id` (or current snapshot when `None`).
    pub async fn read_snapshot_files(
        &self,
        snapshot_id: Option<i64>,
    ) -> Result<
        (
            IcebergTableMetadata,
            Option<IcebergSnapshot>,
            Vec<(i64, IcebergDataFile)>,
            Vec<(i64, IcebergDataFile)>,
        ),
        LakeError,
    > {
        let meta = self.metadata();
        let Some(snap) = Self::resolve_snapshot(&meta, snapshot_id, None)? else {
            return Ok((meta, None, Vec::new(), Vec::new()));
        };
        let manifest_list_key = normalize_object_key(&self.store_root_uri, &snap.manifest_list)?;
        let ml_bytes = self.store.get(&manifest_list_key).await?;
        let ml_entries = read_manifest_list(&ml_bytes)?;

        let mut data_files = Vec::new();
        let mut delete_files = Vec::new();
        for ml in &ml_entries {
            let m_key = normalize_object_key(&self.store_root_uri, &ml.manifest_path)?;
            let m_bytes = self.store.get(&m_key).await?;
            let entries = read_manifest(&m_bytes)?;
            for entry in entries {
                if entry.status == ManifestStatus::Deleted {
                    continue;
                }
                let seq = entry.sequence_number.unwrap_or(ml.sequence_number);
                match entry.data_file.content {
                    DataFileContent::Data => data_files.push((seq, entry.data_file)),
                    DataFileContent::PositionDeletes => delete_files.push((seq, entry.data_file)),
                    DataFileContent::EqualityDeletes => {
                        return Err(LakeError::Unsupported(
                            "Iceberg v2 equality delete files are not supported".to_string(),
                        ));
                    }
                }
            }
        }
        Ok((meta, Some(snap), data_files, delete_files))
    }

    /// Commit a new Iceberg snapshot referencing existing Parquet data and optional position-delete
    /// files without copying any data file bytes.
    pub async fn commit_existing_files(
        &self,
        data_files: Vec<IcebergDataFile>,
        delete_files: Vec<IcebergDataFile>,
        operation: &str,
    ) -> Result<TableSnapshot, LakeError> {
        let _commit_guard = self.commit_lock.lock().await;
        let base_meta = self.metadata();
        let active_schema = base_meta.current_schema()?.clone();
        let active_spec = base_meta.default_partition_spec();
        let next_seq = base_meta.last_sequence_number + 1;
        let now_ms = chrono::Utc::now().timestamp_millis();
        let new_snapshot_id = next_snapshot_id(&base_meta);
        let parent_id = base_meta.current_snapshot_id;

        let mut manifest_list_entries = if operation.eq_ignore_ascii_case("overwrite") {
            Vec::new()
        } else if let Some(pid) = parent_id {
            if let Some(parent_snap) = base_meta.snapshots.iter().find(|s| s.snapshot_id == pid) {
                let ml_key =
                    normalize_object_key(&self.store_root_uri, &parent_snap.manifest_list)?;
                let ml_bytes = self.store.get(&ml_key).await?;
                read_manifest_list(&ml_bytes)?
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };

        let table_rel = table_relative_prefix(&self.store_root_uri, &base_meta.location);
        let base_uri = warehouse_base_uri(&self.store_root_uri, &base_meta.location, &table_rel);
        let mut created_metadata_keys: Vec<String> = Vec::new();
        let mut added_rows = 0i64;
        let mut added_files = 0i32;

        let commit_flow: Result<IcebergSnapshot, LakeError> = async {
            if !data_files.is_empty() {
                let mut entries = Vec::with_capacity(data_files.len());
                let mut part_acc = init_partition_accumulators(&active_spec);
                for df in &data_files {
                    added_rows = added_rows.saturating_add(df.record_count);
                    added_files += 1;
                    update_partition_accumulators(&active_spec, &df.partition, &mut part_acc);
                    entries.push(ManifestEntry {
                        status: ManifestStatus::Added,
                        snapshot_id: Some(new_snapshot_id),
                        sequence_number: Some(next_seq),
                        file_sequence_number: Some(next_seq),
                        data_file: df.clone(),
                    });
                }
                let part_summaries = finalize_partition_summaries(part_acc);
                let manifest_bytes = write_manifest(
                    &active_schema,
                    &active_spec,
                    &entries,
                    base_meta.format_version,
                )?;
                let manifest_rel = format!("{table_rel}metadata/{}-m0.avro", uuid::Uuid::new_v4());
                let manifest_len = manifest_bytes.len() as i64;
                self.store
                    .put(&manifest_rel, Bytes::from(manifest_bytes))
                    .await?;
                created_metadata_keys.push(manifest_rel.clone());
                let manifest_uri = join_location_uri(&base_uri, &manifest_rel);
                manifest_list_entries.push(ManifestListEntry {
                    manifest_path: manifest_uri,
                    manifest_length: manifest_len,
                    partition_spec_id: active_spec.spec_id,
                    content: 0,
                    sequence_number: next_seq,
                    min_sequence_number: next_seq,
                    added_snapshot_id: new_snapshot_id,
                    added_files_count: added_files,
                    existing_files_count: 0,
                    deleted_files_count: 0,
                    added_rows_count: added_rows,
                    existing_rows_count: 0,
                    deleted_rows_count: 0,
                    partitions: part_summaries,
                });
            }

            if !delete_files.is_empty() {
                let mut del_rows = 0i64;
                let mut del_count = 0i32;
                let mut del_entries = Vec::with_capacity(delete_files.len());
                for df in &delete_files {
                    del_rows = del_rows.saturating_add(df.record_count);
                    del_count += 1;
                    del_entries.push(ManifestEntry {
                        status: ManifestStatus::Added,
                        snapshot_id: Some(new_snapshot_id),
                        sequence_number: Some(next_seq),
                        file_sequence_number: Some(next_seq),
                        data_file: df.clone(),
                    });
                }
                let del_manifest_bytes = write_manifest(
                    &active_schema,
                    &active_spec,
                    &del_entries,
                    base_meta.format_version,
                )?;
                let del_manifest_rel = format!(
                    "{table_rel}metadata/{}-m1-deletes.avro",
                    uuid::Uuid::new_v4()
                );
                let del_manifest_len = del_manifest_bytes.len() as i64;
                self.store
                    .put(&del_manifest_rel, Bytes::from(del_manifest_bytes))
                    .await?;
                created_metadata_keys.push(del_manifest_rel.clone());
                let del_manifest_uri = join_location_uri(&base_uri, &del_manifest_rel);
                manifest_list_entries.push(ManifestListEntry {
                    manifest_path: del_manifest_uri,
                    manifest_length: del_manifest_len,
                    partition_spec_id: active_spec.spec_id,
                    content: 1,
                    sequence_number: next_seq,
                    min_sequence_number: next_seq,
                    added_snapshot_id: new_snapshot_id,
                    added_files_count: del_count,
                    existing_files_count: 0,
                    deleted_files_count: 0,
                    added_rows_count: del_rows,
                    existing_rows_count: 0,
                    deleted_rows_count: 0,
                    partitions: Vec::new(),
                });
            }

            let ml_bytes = write_manifest_list(&manifest_list_entries, base_meta.format_version)?;
            let ml_rel = format!(
                "{table_rel}metadata/snap-{new_snapshot_id}-1-{}.avro",
                uuid::Uuid::new_v4()
            );
            self.store.put(&ml_rel, Bytes::from(ml_bytes)).await?;
            created_metadata_keys.push(ml_rel.clone());
            let ml_uri = join_location_uri(&base_uri, &ml_rel);

            let mut summary = HashMap::new();
            summary.insert("operation".to_string(), operation.to_string());
            summary.insert("added-data-files".to_string(), added_files.to_string());
            summary.insert("added-records".to_string(), added_rows.to_string());

            let new_snapshot = IcebergSnapshot {
                snapshot_id: new_snapshot_id,
                parent_snapshot_id: parent_id,
                sequence_number: next_seq,
                timestamp_ms: now_ms,
                manifest_list: ml_uri,
                summary,
                schema_id: Some(base_meta.current_schema_id),
            };

            let mut updated = base_meta.clone();
            updated.last_sequence_number = next_seq;
            updated.last_updated_ms = now_ms;
            updated.current_snapshot_id = Some(new_snapshot_id);
            updated.snapshots.push(new_snapshot.clone());
            updated.snapshot_log.push(SnapshotLogEntry {
                timestamp_ms: now_ms,
                snapshot_id: new_snapshot_id,
            });
            updated.refs.insert(
                "main".to_string(),
                SnapshotRef {
                    snapshot_id: new_snapshot_id,
                    ref_type: "branch".to_string(),
                },
            );

            let committed = self
                .committer
                .commit_snapshot(parent_id, new_snapshot.clone(), updated)
                .await?;
            let new_arrow_schema = iceberg_schema_to_arrow(committed.current_schema()?)?;
            *self
                .metadata
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = committed;
            *self
                .schema
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = new_arrow_schema;
            Ok(new_snapshot)
        }
        .await;

        match commit_flow {
            Ok(snap) => Ok(snap.to_table_snapshot()),
            Err(err) => {
                for key in created_metadata_keys {
                    let _ = self.store.delete(&key).await;
                }
                Err(err)
            }
        }
    }
}

#[async_trait]
impl LakeTable for IcebergTable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn identifier(&self) -> &TableIdentifier {
        &self.identifier
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(
            &self
                .schema
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    fn current_snapshot(&self) -> Option<TableSnapshot> {
        let meta = self.metadata();
        let cur_id = meta.current_snapshot_id?;
        meta.snapshots
            .iter()
            .find(|s| s.snapshot_id == cur_id)
            .map(IcebergSnapshot::to_table_snapshot)
    }

    fn snapshots(&self) -> Vec<TableSnapshot> {
        self.metadata()
            .snapshots
            .iter()
            .map(IcebergSnapshot::to_table_snapshot)
            .collect()
    }

    async fn plan_scan(&self, request: &ScanRequest) -> Result<ScanPlan, LakeError> {
        let meta = self.metadata();
        let active_spec = meta.default_partition_spec();

        let Some(snap) =
            Self::resolve_snapshot(&meta, request.snapshot_id, request.as_of_timestamp_ms)?
        else {
            let arrow_schema = iceberg_schema_to_arrow(meta.current_schema()?)?;
            return Ok(ScanPlan {
                store: Arc::clone(&self.store),
                schema: arrow_schema,
                files: Vec::new(),
                inlined_batches: Vec::new(),
                columns: request.columns.clone(),
                filter: request.filter.clone(),
                batch_size: request.batch_size,
                limit: request.limit,
            });
        };

        let active_schema = meta.schema_for_snapshot(&snap)?.clone();
        let arrow_schema = iceberg_schema_to_arrow(&active_schema)?;

        let ml_key = normalize_object_key(&self.store_root_uri, &snap.manifest_list)?;
        let ml_bytes = self.store.get(&ml_key).await?;
        let ml_entries = read_manifest_list(&ml_bytes)?;
        let kept_manifests = prune_manifest_list(
            &ml_entries,
            &active_spec,
            &active_schema,
            request.filter.as_ref(),
        );

        let mut data_entries: Vec<(i64, ManifestEntry)> = Vec::new();
        let mut delete_entries: Vec<(i64, String)> = Vec::new();

        for ml in kept_manifests {
            let m_key = normalize_object_key(&self.store_root_uri, &ml.manifest_path)?;
            let m_bytes = self.store.get(&m_key).await?;
            let entries = read_manifest(&m_bytes)?;
            if ml.content == 1 {
                for entry in entries {
                    if entry.status == ManifestStatus::Deleted {
                        continue;
                    }
                    match entry.data_file.content {
                        DataFileContent::PositionDeletes => {
                            if !entry.data_file.file_format.eq_ignore_ascii_case("parquet") {
                                return Err(LakeError::Unsupported(format!(
                                    "unsupported Iceberg delete file format '{}'",
                                    entry.data_file.file_format
                                )));
                            }
                            let del_key = normalize_object_key(
                                &self.store_root_uri,
                                &entry.data_file.file_path,
                            )?;
                            let seq = entry.sequence_number.unwrap_or(ml.sequence_number);
                            delete_entries.push((seq, del_key));
                        }
                        DataFileContent::EqualityDeletes => {
                            return Err(LakeError::Unsupported(
                                "Iceberg v2 equality deletes are not supported".to_string(),
                            ));
                        }
                        DataFileContent::Data => {}
                    }
                }
            } else {
                for entry in
                    prune_manifest_entries(&entries, &active_schema, request.filter.as_ref())
                {
                    match entry.data_file.content {
                        DataFileContent::Data => {
                            if !entry.data_file.file_format.eq_ignore_ascii_case("parquet") {
                                return Err(LakeError::Unsupported(format!(
                                    "unsupported Iceberg data file format '{}'",
                                    entry.data_file.file_format
                                )));
                            }
                            let seq = entry.sequence_number.unwrap_or(ml.sequence_number);
                            data_entries.push((seq, entry.clone()));
                        }
                        DataFileContent::PositionDeletes => {
                            if !entry.data_file.file_format.eq_ignore_ascii_case("parquet") {
                                return Err(LakeError::Unsupported(format!(
                                    "unsupported Iceberg delete file format '{}'",
                                    entry.data_file.file_format
                                )));
                            }
                            let del_key = normalize_object_key(
                                &self.store_root_uri,
                                &entry.data_file.file_path,
                            )?;
                            let seq = entry.sequence_number.unwrap_or(ml.sequence_number);
                            delete_entries.push((seq, del_key));
                        }
                        DataFileContent::EqualityDeletes => {
                            return Err(LakeError::Unsupported(
                                "Iceberg v2 equality deletes are not supported".to_string(),
                            ));
                        }
                    }
                }
            }
        }

        let mut planned_files = Vec::with_capacity(data_entries.len());
        for (data_seq, entry) in data_entries {
            let df = &entry.data_file;
            let key = normalize_object_key(&self.store_root_uri, &df.file_path)?;
            let stats = data_file_to_column_stats(df, &active_schema);
            let applicable_deletes: Vec<String> = delete_entries
                .iter()
                .filter(|(del_seq, _)| *del_seq >= data_seq)
                .map(|(_, path)| path.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            planned_files.push(DataFileEntry {
                path: key,
                file_size_bytes: df.file_size_in_bytes.max(0) as u64,
                record_count: df.record_count.max(0) as u64,
                partition_values: df.partition.clone(),
                column_stats: stats,
                delete_files: applicable_deletes,
            });
        }

        Ok(ScanPlan {
            store: Arc::clone(&self.store),
            schema: arrow_schema,
            files: planned_files,
            inlined_batches: Vec::new(),
            columns: request.columns.clone(),
            filter: request.filter.clone(),
            batch_size: request.batch_size,
            limit: request.limit,
        })
    }

    async fn append_batches(&self, batches: Vec<RecordBatch>) -> Result<TableSnapshot, LakeError> {
        self.append_batches_with_options(batches, ParquetWriteOptions::default())
            .await
    }

    async fn append_batches_with_options(
        &self,
        batches: Vec<RecordBatch>,
        mut opts: ParquetWriteOptions,
    ) -> Result<TableSnapshot, LakeError> {
        let meta = self.metadata();
        let active_schema = meta.current_schema()?.clone();
        let active_spec = meta.default_partition_spec();
        let arrow_schema = iceberg_schema_to_arrow(&active_schema)?;

        let table_rel = table_relative_prefix(&self.store_root_uri, &meta.location);
        let base_uri = warehouse_base_uri(&self.store_root_uri, &meta.location, &table_rel);
        opts.field_ids = active_schema.field_id_map();

        let grouped = partition_batches_by_spec(&active_spec, &active_schema, &batches)?;
        let mut created_data_keys: Vec<String> = Vec::new();
        let mut data_files: Vec<IcebergDataFile> = Vec::with_capacity(grouped.len());

        let write_result: Result<(), LakeError> = async {
            for (partition_values, part_batches) in grouped {
                let data_rel = format!("{table_rel}data/{}.parquet", uuid::Uuid::new_v4());
                let written = write_parquet_to_storage(
                    &self.store,
                    &data_rel,
                    &arrow_schema,
                    &part_batches,
                    &opts,
                )
                .await?;
                created_data_keys.push(data_rel);
                let data_uri = join_location_uri(&base_uri, &written.path);
                data_files.push(written_file_to_iceberg_data_file(
                    &written,
                    data_uri,
                    partition_values,
                ));
            }
            Ok(())
        }
        .await;

        if let Err(err) = write_result {
            for key in created_data_keys {
                let _ = self.store.delete(&key).await;
            }
            return Err(err);
        }

        match self
            .commit_existing_files(data_files, Vec::new(), "append")
            .await
        {
            Ok(snap) => Ok(snap),
            Err(err) => {
                for key in created_data_keys {
                    let _ = self.store.delete(&key).await;
                }
                Err(err)
            }
        }
    }
}

/// Build an [`IcebergDataFile`] directly from a [`WrittenDataFile`].
#[must_use]
pub fn written_file_to_iceberg_data_file(
    written: &WrittenDataFile,
    file_uri: String,
    partition: HashMap<String, Option<ScalarValue>>,
) -> IcebergDataFile {
    let mut column_sizes = HashMap::new();
    let mut value_counts = HashMap::new();
    let mut null_value_counts = HashMap::new();
    let mut nan_value_counts = HashMap::new();
    let mut lower_bounds = HashMap::new();
    let mut upper_bounds = HashMap::new();

    for st in &written.column_stats {
        column_sizes.insert(st.field_id, st.column_size_bytes as i64);
        if let Some(vc) = st.value_count {
            value_counts.insert(st.field_id, vc as i64);
        }
        if let Some(nc) = st.null_count {
            null_value_counts.insert(st.field_id, nc as i64);
        }
        if let Some(nan) = st.nan_count {
            nan_value_counts.insert(st.field_id, nan as i64);
        }
        if let Some(lo) = &st.lower_bound {
            lower_bounds.insert(st.field_id, encode_iceberg_single_value(lo));
        }
        if let Some(hi) = &st.upper_bound {
            upper_bounds.insert(st.field_id, encode_iceberg_single_value(hi));
        }
    }

    IcebergDataFile {
        content: DataFileContent::Data,
        file_path: file_uri,
        file_format: "PARQUET".to_string(),
        partition,
        record_count: written.record_count as i64,
        file_size_in_bytes: written.file_size_bytes as i64,
        column_sizes,
        value_counts,
        null_value_counts,
        nan_value_counts,
        lower_bounds,
        upper_bounds,
        equality_ids: Vec::new(),
        sort_order_id: None,
    }
}

fn next_snapshot_id(meta: &IcebergTableMetadata) -> i64 {
    let max_existing = meta
        .snapshots
        .iter()
        .map(|s| s.snapshot_id)
        .max()
        .unwrap_or(0);
    let candidate = chrono::Utc::now().timestamp_millis();
    candidate.max(max_existing + 1)
}

fn table_relative_prefix(store_root_uri: &str, location: &str) -> String {
    if let Ok(parsed) = url::Url::parse(location) {
        if parsed.scheme() == "file" || parsed.scheme() == "local" {
            if let Ok(root_url) = url::Url::parse(store_root_uri)
                && (root_url.scheme() == "file" || root_url.scheme() == "local")
            {
                let root_path = root_url.path().trim_end_matches('/');
                let loc_path = parsed.path().trim_end_matches('/');
                if let Some(rest) = loc_path.strip_prefix(root_path) {
                    let clean = rest.trim_matches('/');
                    return if clean.is_empty() {
                        String::new()
                    } else {
                        format!("{clean}/")
                    };
                }
            }
            return String::new();
        }
        let path = parsed.path().trim_matches('/');
        if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        }
    } else {
        let trimmed = location.trim_matches('/');
        if trimmed.is_empty() {
            String::new()
        } else {
            format!("{trimmed}/")
        }
    }
}

fn warehouse_base_uri(store_root_uri: &str, location: &str, table_rel: &str) -> String {
    if let Ok(parsed) = url::Url::parse(location) {
        if parsed.scheme() == "file" || parsed.scheme() == "local" {
            if !table_rel.is_empty() {
                return store_root_uri.trim_end_matches('/').to_string();
            }
            return location.trim_end_matches('/').to_string();
        }
        let trimmed = location.trim_end_matches('/');
        let rel_no_slash = table_rel.trim_end_matches('/');
        if !rel_no_slash.is_empty()
            && let Some(prefix) = trimmed.strip_suffix(rel_no_slash)
        {
            return prefix.trim_end_matches('/').to_string();
        }
        return trimmed.to_string();
    }
    String::new()
}

struct PartitionSummaryAcc {
    contains_null: bool,
    contains_nan: Option<bool>,
    lower: Option<ScalarValue>,
    upper: Option<ScalarValue>,
}

fn init_partition_accumulators(spec: &IcebergPartitionSpec) -> Vec<PartitionSummaryAcc> {
    spec.fields
        .iter()
        .map(|_| PartitionSummaryAcc {
            contains_null: false,
            contains_nan: None,
            lower: None,
            upper: None,
        })
        .collect()
}

fn update_partition_accumulators(
    spec: &IcebergPartitionSpec,
    partition: &HashMap<String, Option<ScalarValue>>,
    acc: &mut [PartitionSummaryAcc],
) {
    for (pf, summary) in spec.fields.iter().zip(acc.iter_mut()) {
        match partition.get(&pf.name).and_then(Option::as_ref) {
            None => summary.contains_null = true,
            Some(val) => {
                if val.is_nan() {
                    summary.contains_nan = Some(true);
                    continue;
                }
                if matches!(val, ScalarValue::Float32(_) | ScalarValue::Float64(_))
                    && summary.contains_nan.is_none()
                {
                    summary.contains_nan = Some(false);
                }
                match &mut summary.lower {
                    Some(cur) => {
                        if val.partial_cmp_compatible(cur) == Some(Ordering::Less) {
                            *cur = val.clone();
                        }
                    }
                    None => summary.lower = Some(val.clone()),
                }
                match &mut summary.upper {
                    Some(cur) => {
                        if val.partial_cmp_compatible(cur) == Some(Ordering::Greater) {
                            *cur = val.clone();
                        }
                    }
                    None => summary.upper = Some(val.clone()),
                }
            }
        }
    }
}

fn finalize_partition_summaries(acc: Vec<PartitionSummaryAcc>) -> Vec<FieldSummary> {
    acc.into_iter()
        .map(|a| FieldSummary {
            contains_null: a.contains_null,
            contains_nan: a.contains_nan,
            lower_bound: a.lower.as_ref().map(encode_iceberg_single_value),
            upper_bound: a.upper.as_ref().map(encode_iceberg_single_value),
        })
        .collect()
}

type PartitionKey = Vec<Option<Vec<u8>>>;
type PartitionMap = HashMap<String, Option<ScalarValue>>;
type PartitionedBatches = Vec<(PartitionMap, Vec<RecordBatch>)>;

fn partition_batches_by_spec(
    spec: &IcebergPartitionSpec,
    schema: &IcebergSchema,
    batches: &[RecordBatch],
) -> Result<PartitionedBatches, LakeError> {
    if spec.fields.is_empty() || batches.iter().all(|b| b.num_rows() == 0) {
        let mut empty_part = HashMap::new();
        for pf in &spec.fields {
            empty_part.insert(pf.name.clone(), None);
        }
        return Ok(vec![(empty_part, batches.to_vec())]);
    }
    let parsed_spec = spec.to_partition_spec()?;

    let mut group_order: Vec<PartitionKey> = Vec::new();
    let mut group_parts: Vec<PartitionMap> = Vec::new();
    let mut group_batches: Vec<Vec<RecordBatch>> = Vec::new();

    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let mut row_keys: Vec<(PartitionKey, PartitionMap)> = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let mut key_bytes = Vec::with_capacity(parsed_spec.fields.len());
            let mut part_map = HashMap::with_capacity(parsed_spec.fields.len());
            for pf in &parsed_spec.fields {
                let raw_val = schema.field_by_id(pf.source_id).and_then(|src_field| {
                    let idx = batch.schema().index_of(&src_field.name).ok()?;
                    extract_scalar_at(batch.column(idx).as_ref(), batch.schema().field(idx), row)
                });
                let transformed = apply_partition_transform(raw_val.as_ref(), &pf.transform)?;
                key_bytes.push(transformed.as_ref().map(encode_iceberg_single_value));
                part_map.insert(pf.name.clone(), transformed);
            }
            row_keys.push((key_bytes, part_map));
        }

        let mut batch_group_indices: HashMap<usize, Vec<usize>> = HashMap::new();
        for (row, (key_bytes, part_map)) in row_keys.into_iter().enumerate() {
            let g_idx = if let Some(pos) = group_order.iter().position(|k| k == &key_bytes) {
                pos
            } else {
                let pos = group_order.len();
                group_order.push(key_bytes);
                group_parts.push(part_map);
                group_batches.push(Vec::new());
                pos
            };
            batch_group_indices.entry(g_idx).or_default().push(row);
        }

        if batch_group_indices.len() == 1 {
            let (&g_idx, _) = batch_group_indices.iter().next().unwrap();
            group_batches[g_idx].push(batch.clone());
        } else {
            for (g_idx, rows) in batch_group_indices {
                let mut mask = vec![false; batch.num_rows()];
                for r in rows {
                    mask[r] = true;
                }
                let bool_mask = BooleanArray::from(mask);
                let sub = filter_record_batch(batch, &bool_mask)?;
                group_batches[g_idx].push(sub);
            }
        }
    }

    Ok(group_parts.into_iter().zip(group_batches).collect())
}

fn extract_scalar_at(
    array: &dyn Array,
    field: &arrow_schema::Field,
    row: usize,
) -> Option<ScalarValue> {
    if row >= array.len() || array.is_null(row) {
        return None;
    }
    match array.data_type() {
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
        DataType::Date32 => Some(ScalarValue::Date32(
            array.as_primitive::<Date32Type>().value(row),
        )),
        DataType::Time64(TimeUnit::Microsecond) => Some(ScalarValue::Time64Micros(
            array.as_primitive::<Time64MicrosecondType>().value(row),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Some(ScalarValue::TimestampMicros(
            array.as_primitive::<TimestampMicrosecondType>().value(row),
        )),
        DataType::FixedSizeBinary(16)
            if field
                .metadata()
                .get("ARROW:extension:name")
                .is_some_and(|n| n == "arrow.uuid") =>
        {
            let b = array.as_fixed_size_binary().value(row);
            let mut u = [0u8; 16];
            u.copy_from_slice(b);
            Some(ScalarValue::Uuid(u))
        }
        DataType::FixedSizeBinary(_) => Some(ScalarValue::Binary(
            array.as_fixed_size_binary().value(row).to_vec(),
        )),
        _ => None,
    }
}
