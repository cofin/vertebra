//! [`DuckLakeTable`] supporting Parquet scans, delete files, data inlining, flush, and ACID commits.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, FixedSizeBinaryBuilder,
    Float32Builder, Float64Builder, Int32Builder, Int64Builder, LargeBinaryBuilder,
    LargeStringBuilder, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use async_trait::async_trait;
use vertebra_storage::store::ObjectStoreEngine;

use crate::catalog::{
    DataFileEntry, LakeTable, TableIdentifier, TableSnapshot, normalize_object_key,
    validate_raw_path_no_traversal,
};
use crate::ducklake::catalog::{DuckLakeCatalogConfig, read_latest_snapshot_full};
use crate::ducklake::schema::{
    create_inlined_table_ddl, ducklake_inlined_table_name, scalar_to_stat_string,
    stat_string_to_scalar, validate_sql_identifier,
};
use crate::ducklake::sql_backend::{
    DuckLakeSqlBackend, DuckLakeSqlDialect, DuckLakeSqlTransaction, SqlParam, SqlRow,
    is_oracle_already_exists, snapshot_time_param,
};
use crate::error::LakeError;
use crate::parquet_io::{
    ColumnStats, ParquetWriteOptions, prune_data_files, write_parquet_to_storage,
};
use crate::scan::{ScanPlan, ScanRequest};

/// Snapshot-resolved DuckLake data file record used by scans and Iceberg projection.
#[derive(Clone, Debug)]
pub struct DuckLakeDataFileRecord {
    pub data_file_id: i64,
    pub path: String,
    pub path_is_relative: bool,
    pub record_count: u64,
    pub file_size_bytes: u64,
    pub column_stats: Vec<ColumnStats>,
}

/// Snapshot-resolved DuckLake position-delete file record.
#[derive(Clone, Debug)]
pub struct DuckLakeDeleteFileRecord {
    pub delete_file_id: i64,
    pub data_file_id: i64,
    pub path: String,
    pub path_is_relative: bool,
    pub delete_count: u64,
    pub file_size_bytes: u64,
}

/// DuckLake table handle implementing [`LakeTable`].
pub struct DuckLakeTable {
    identifier: TableIdentifier,
    table_id: i64,
    schema_id: i64,
    schema_version: i64,
    table_path: String,
    schema: SchemaRef,
    column_ids: Vec<(i64, String)>,
    backend: Arc<dyn DuckLakeSqlBackend>,
    store: Arc<ObjectStoreEngine>,
    config: DuckLakeCatalogConfig,
    cached_snapshots: RwLock<Vec<TableSnapshot>>,
}

impl DuckLakeTable {
    #[allow(
        clippy::too_many_arguments,
        reason = "internal table constructor mirroring catalog row fields"
    )]
    pub(crate) fn new(
        identifier: TableIdentifier,
        table_id: i64,
        schema_id: i64,
        schema_version: i64,
        table_path: String,
        schema: SchemaRef,
        column_ids: Vec<(i64, String)>,
        backend: Arc<dyn DuckLakeSqlBackend>,
        store: Arc<ObjectStoreEngine>,
        config: DuckLakeCatalogConfig,
    ) -> Self {
        Self {
            identifier,
            table_id,
            schema_id,
            schema_version,
            table_path,
            schema,
            column_ids,
            backend,
            store,
            config,
            cached_snapshots: RwLock::new(Vec::new()),
        }
    }

    /// Return the DuckLake numeric `table_id`.
    #[must_use]
    pub const fn table_id(&self) -> i64 {
        self.table_id
    }

    /// Return the DuckLake numeric `schema_id`.
    #[must_use]
    pub const fn schema_id(&self) -> i64 {
        self.schema_id
    }

    /// Return the underlying [`ObjectStoreEngine`].
    #[must_use]
    pub fn store(&self) -> &Arc<ObjectStoreEngine> {
        &self.store
    }

    /// Return the ordered `(column_id, column_name)` mapping for this table.
    #[must_use]
    pub fn column_ids(&self) -> &[(i64, String)] {
        &self.column_ids
    }

    /// Resolve a `ducklake_data_file`/`ducklake_delete_file` path into a confined storage key,
    /// rejecting path traversal, cross-scheme, and root-escape attempts.
    pub fn resolve_object_key(
        &self,
        path: &str,
        path_is_relative: bool,
    ) -> Result<String, LakeError> {
        validate_raw_path_no_traversal(path)?;
        let trimmed = path.trim();
        if !path_is_relative {
            if trimmed.contains("://") || trimmed.starts_with('/') {
                return normalize_object_key(&self.config.data_path, trimmed);
            }
            return Ok(trimmed.to_string());
        }
        if trimmed.contains("://") || trimmed.starts_with('/') {
            return Err(LakeError::InvalidInput(format!(
                "relative DuckLake path '{path}' must not be an absolute path or URI"
            )));
        }
        let base = strip_storage_scheme(&self.config.data_path);
        let rel = trimmed.trim_start_matches('/');
        if rel.is_empty() {
            return Err(LakeError::InvalidInput(
                "DuckLake object path must not be empty".to_string(),
            ));
        }
        if base.is_empty() {
            Ok(rel.to_string())
        } else {
            Ok(format!("{}/{rel}", base.trim_end_matches('/')))
        }
    }

    /// Refresh the locally cached snapshot list from `ducklake_snapshot`.
    pub async fn refresh_snapshots(&self) -> Result<Vec<TableSnapshot>, LakeError> {
        let mut tx = self.backend.begin().await?;
        let res = tx
            .query(
                "SELECT s.snapshot_id, s.snapshot_time, s.schema_version, c.changes_made \
                 FROM ducklake_snapshot s \
                 LEFT JOIN ducklake_snapshot_changes c ON s.snapshot_id = c.snapshot_id \
                 ORDER BY s.snapshot_id ASC",
                &[],
            )
            .await;
        let rows = match res {
            Ok(r) => {
                tx.commit().await?;
                r
            }
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };

        let mut snapshots = Vec::with_capacity(rows.len());
        let mut prev_id: Option<i64> = None;
        for row in rows {
            let sid = row.get(0).and_then(SqlParam::as_i64).unwrap_or(0);
            let ts_ms = row
                .get(1)
                .and_then(SqlParam::as_timestamp_millis)
                .unwrap_or(0);
            let mut summary = HashMap::new();
            if let Some(changes) = row.get(3).and_then(SqlParam::as_str) {
                summary.insert("changes_made".to_string(), changes.to_string());
            }
            snapshots.push(TableSnapshot {
                snapshot_id: sid,
                parent_snapshot_id: prev_id,
                sequence_number: sid,
                timestamp_ms: ts_ms,
                manifest_list: None,
                summary,
            });
            prev_id = Some(sid);
        }
        *self
            .cached_snapshots
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = snapshots.clone();
        Ok(snapshots)
    }

    async fn resolve_target_snapshot_id(
        &self,
        snapshot_id: Option<i64>,
        as_of_timestamp_ms: Option<i64>,
    ) -> Result<i64, LakeError> {
        if snapshot_id.is_some() && as_of_timestamp_ms.is_some() {
            return Err(LakeError::InvalidInput(
                "cannot specify both snapshot_id and as_of_timestamp_ms".to_string(),
            ));
        }
        let snaps = self.refresh_snapshots().await?;
        if let Some(sid) = snapshot_id {
            if snaps.iter().any(|s| s.snapshot_id == sid) {
                return Ok(sid);
            }
            return Err(LakeError::NotFound(format!(
                "DuckLake snapshot {sid} not found"
            )));
        }
        if let Some(ts) = as_of_timestamp_ms {
            let found = snaps
                .iter()
                .filter(|s| s.timestamp_ms <= ts)
                .max_by_key(|s| (s.timestamp_ms, s.snapshot_id))
                .ok_or_else(|| {
                    LakeError::NotFound(format!(
                        "no DuckLake snapshot found at or before timestamp {ts} ms"
                    ))
                })?;
            return Ok(found.snapshot_id);
        }
        snaps
            .last()
            .map(|s| s.snapshot_id)
            .ok_or_else(|| LakeError::NotFound("DuckLake catalog has no snapshots".to_string()))
    }

    /// Return the active Parquet data files, delete files, and live inlined row count at
    /// `snapshot_id` (or the latest snapshot when `None`).
    pub async fn list_active_snapshot_files(
        &self,
        snapshot_id: Option<i64>,
    ) -> Result<
        (
            i64,
            Vec<DuckLakeDataFileRecord>,
            Vec<DuckLakeDeleteFileRecord>,
            u64,
        ),
        LakeError,
    > {
        let target_snap = self.resolve_target_snapshot_id(snapshot_id, None).await?;
        let dialect = self.backend.dialect();
        let mut tx = self.backend.begin().await?;
        let res = async {
            let (data_files, delete_files) =
                self.query_active_files_in_tx(&mut *tx, target_snap).await?;
            let inlined_tables = self.query_inlined_table_names(&mut *tx).await?;
            let mut inlined_count = 0u64;
            for tbl_name in &inlined_tables {
                validate_sql_identifier(tbl_name)?;
                let sql = dialect.render_sql(&format!(
                    "SELECT COUNT(*) FROM {} WHERE begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)",
                    dialect.quote_ident(tbl_name)
                ));
                let rows = tx
                    .query(
                        &sql,
                        &[SqlParam::Int64(target_snap), SqlParam::Int64(target_snap)],
                    )
                    .await?;
                let cnt = rows
                    .first()
                    .and_then(|r| r.get(0))
                    .and_then(SqlParam::as_i64)
                    .unwrap_or(0)
                    .max(0) as u64;
                inlined_count = inlined_count.saturating_add(cnt);
            }
            Ok((data_files, delete_files, inlined_count))
        }
        .await;
        let (data_files, delete_files, inlined_count) = match res {
            Ok(v) => {
                tx.commit().await?;
                v
            }
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };
        Ok((target_snap, data_files, delete_files, inlined_count))
    }

    async fn query_inlined_table_names(
        &self,
        tx: &mut dyn DuckLakeSqlTransaction,
    ) -> Result<Vec<String>, LakeError> {
        let dialect = self.backend.dialect();
        let sql = dialect.render_sql(
            "SELECT table_name FROM ducklake_inlined_data_tables WHERE table_id = ? ORDER BY schema_version ASC",
        );
        let rows = tx.query(&sql, &[SqlParam::Int64(self.table_id)]).await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.get(0).and_then(SqlParam::as_str).map(str::to_string))
            .collect())
    }

    async fn query_active_files_in_tx(
        &self,
        tx: &mut dyn DuckLakeSqlTransaction,
        target_snap: i64,
    ) -> Result<(Vec<DuckLakeDataFileRecord>, Vec<DuckLakeDeleteFileRecord>), LakeError> {
        let dialect = self.backend.dialect();
        let df_sql = dialect.render_sql(
            "SELECT data_file_id, path, path_is_relative, record_count, file_size_bytes \
             FROM ducklake_data_file \
             WHERE table_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) \
             ORDER BY file_order ASC, data_file_id ASC",
        );
        let df_rows = tx
            .query(
                &df_sql,
                &[
                    SqlParam::Int64(self.table_id),
                    SqlParam::Int64(target_snap),
                    SqlParam::Int64(target_snap),
                ],
            )
            .await?;

        let stats_sql = dialect.render_sql(
            "SELECT data_file_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan \
             FROM ducklake_file_column_stats WHERE table_id = ?",
        );
        let stat_rows = tx
            .query(&stats_sql, &[SqlParam::Int64(self.table_id)])
            .await?;

        let mut stats_by_file: HashMap<i64, Vec<ColumnStats>> = HashMap::new();
        for row in stat_rows {
            let fid = row.get(0).and_then(SqlParam::as_i64).unwrap_or(0);
            let cid = row.get(1).and_then(SqlParam::as_i64).unwrap_or(0);
            let Some((_, col_name)) = self.column_ids.iter().find(|(id, _)| *id == cid) else {
                continue;
            };
            let Ok(field) = self.schema.field_with_name(col_name) else {
                continue;
            };
            let col_size = row.get(2).and_then(SqlParam::as_i64).unwrap_or(0).max(0) as u64;
            let val_cnt = row
                .get(3)
                .and_then(SqlParam::as_i64)
                .filter(|&v| v >= 0)
                .map(|v| v as u64);
            let null_cnt = row
                .get(4)
                .and_then(SqlParam::as_i64)
                .filter(|&v| v >= 0)
                .map(|v| v as u64);
            let min_val = row
                .get(5)
                .and_then(SqlParam::as_str)
                .and_then(|s| stat_string_to_scalar(s, field.data_type()));
            let max_val = row
                .get(6)
                .and_then(SqlParam::as_str)
                .and_then(|s| stat_string_to_scalar(s, field.data_type()));
            let contains_nan = row.get(7).and_then(SqlParam::as_bool);
            let nan_count = match contains_nan {
                Some(true) => Some(1),
                Some(false) => Some(0),
                None => None,
            };
            stats_by_file.entry(fid).or_default().push(ColumnStats {
                field_id: cid as i32,
                column_name: col_name.clone(),
                value_count: val_cnt,
                null_count: null_cnt,
                nan_count,
                lower_bound: min_val,
                upper_bound: max_val,
                column_size_bytes: col_size,
            });
        }

        let mut data_files = Vec::with_capacity(df_rows.len());
        for row in df_rows {
            let fid = row.get(0).and_then(SqlParam::as_i64).unwrap_or(0);
            let path = row
                .get(1)
                .and_then(SqlParam::as_str)
                .unwrap_or_default()
                .to_string();
            let path_is_relative = row.get(2).and_then(SqlParam::as_bool).unwrap_or(true);
            let record_count = row.get(3).and_then(SqlParam::as_i64).unwrap_or(0).max(0) as u64;
            let file_size_bytes = row.get(4).and_then(SqlParam::as_i64).unwrap_or(0).max(0) as u64;
            data_files.push(DuckLakeDataFileRecord {
                data_file_id: fid,
                path,
                path_is_relative,
                record_count,
                file_size_bytes,
                column_stats: stats_by_file.remove(&fid).unwrap_or_default(),
            });
        }

        let del_sql = dialect.render_sql(
            "SELECT delete_file_id, data_file_id, path, path_is_relative, delete_count, file_size_bytes \
             FROM ducklake_delete_file \
             WHERE table_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) \
             ORDER BY delete_file_id ASC",
        );
        let del_rows = tx
            .query(
                &del_sql,
                &[
                    SqlParam::Int64(self.table_id),
                    SqlParam::Int64(target_snap),
                    SqlParam::Int64(target_snap),
                ],
            )
            .await?;
        let mut delete_files = Vec::with_capacity(del_rows.len());
        for row in del_rows {
            delete_files.push(DuckLakeDeleteFileRecord {
                delete_file_id: row.get(0).and_then(SqlParam::as_i64).unwrap_or(0),
                data_file_id: row.get(1).and_then(SqlParam::as_i64).unwrap_or(0),
                path: row
                    .get(2)
                    .and_then(SqlParam::as_str)
                    .unwrap_or_default()
                    .to_string(),
                path_is_relative: row.get(3).and_then(SqlParam::as_bool).unwrap_or(true),
                delete_count: row.get(4).and_then(SqlParam::as_i64).unwrap_or(0).max(0) as u64,
                file_size_bytes: row.get(5).and_then(SqlParam::as_i64).unwrap_or(0).max(0) as u64,
            });
        }

        Ok((data_files, delete_files))
    }

    async fn read_inlined_batches_in_tx(
        &self,
        tx: &mut dyn DuckLakeSqlTransaction,
        target_snap: i64,
    ) -> Result<Vec<RecordBatch>, LakeError> {
        let dialect = self.backend.dialect();
        let tables = self.query_inlined_table_names(tx).await?;
        if tables.is_empty() {
            return Ok(Vec::new());
        }
        let mut col_list = Vec::with_capacity(self.schema.fields().len());
        for f in self.schema.fields() {
            validate_sql_identifier(f.name())?;
            col_list.push(dialect.quote_ident(f.name()));
        }
        let col_select = col_list.join(", ");

        let mut batches = Vec::new();
        for tbl_name in tables {
            validate_sql_identifier(&tbl_name)?;
            let sql = dialect.render_sql(&format!(
                "SELECT {col_select} FROM {} \
                 WHERE begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) \
                 ORDER BY row_id ASC",
                dialect.quote_ident(&tbl_name)
            ));
            let rows = tx
                .query(
                    &sql,
                    &[SqlParam::Int64(target_snap), SqlParam::Int64(target_snap)],
                )
                .await?;
            if !rows.is_empty() {
                batches.push(sql_rows_to_record_batch(&self.schema, &rows)?);
            }
        }
        Ok(batches)
    }

    /// Transactionally flush all live inlined rows from `ducklake_inlined_data_*` tables into one
    /// Parquet data file on `vertebra-storage` with accurate `ducklake_file_column_stats`.
    ///
    /// Returns `Ok(None)` when no live inlined rows exist.
    pub async fn flush_inlined_data(&self) -> Result<Option<TableSnapshot>, LakeError> {
        let dialect = self.backend.dialect();

        // Read live inlined rows first so we write Parquet before holding the write commit.
        let (expected_snap, inlined_tables, batches) = {
            let mut tx = self.backend.begin().await?;
            let read_res = async {
                let (cur_snap, _, _, _) = read_latest_snapshot_full(&mut *tx, dialect).await?;
                let tables = self.query_inlined_table_names(&mut *tx).await?;
                let batches = self.read_inlined_batches_in_tx(&mut *tx, cur_snap).await?;
                Ok((cur_snap, tables, batches))
            }
            .await;
            match read_res {
                Ok(v) => {
                    tx.commit().await?;
                    v
                }
                Err(err) => {
                    let _ = tx.rollback().await;
                    return Err(err);
                }
            }
        };

        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if total_rows == 0 {
            return Ok(None);
        }

        let rel_path = format!("{}{}.parquet", self.table_path, uuid::Uuid::new_v4());
        let storage_key = self.resolve_object_key(&rel_path, true)?;
        let opts = ParquetWriteOptions {
            field_ids: self
                .column_ids
                .iter()
                .map(|(cid, name)| (name.clone(), *cid as i32))
                .collect(),
            ..Default::default()
        };
        let written =
            write_parquet_to_storage(&self.store, &storage_key, &self.schema, &batches, &opts)
                .await?;

        let commit_res = self
            .commit_parquet_file_with_base(
                Some(expected_snap),
                rel_path,
                true,
                written.record_count,
                written.file_size_bytes,
                &written.column_stats,
                &inlined_tables,
                "flush_inlined",
            )
            .await;

        match commit_res {
            Ok(snap) => Ok(Some(snap)),
            Err(err) => {
                let _ = self.store.delete(&storage_key).await;
                Err(err)
            }
        }
    }

    /// Register a position-delete Parquet file for `data_file_id` in a new ACID snapshot.
    pub async fn register_position_delete_file(
        &self,
        data_file_id: i64,
        delete_file_path: String,
        path_is_relative: bool,
        delete_count: u64,
        file_size_bytes: u64,
    ) -> Result<TableSnapshot, LakeError> {
        let _ = self.resolve_object_key(&delete_file_path, path_is_relative)?;
        let dialect = self.backend.dialect();
        let mut tx = self.backend.begin().await?;
        let res = async {
            let (cur_snap, cur_schema_ver, next_cat_id, next_file_id) =
                read_latest_snapshot_full(&mut *tx, dialect).await?;
            let new_snap = cur_snap + 1;
            let del_file_id = next_file_id;
            let now_param = snapshot_time_param(dialect, chrono::Utc::now());

            let ins_snap = dialect.render_sql(
                "INSERT INTO ducklake_snapshot(snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) \
                 VALUES (?, ?, ?, ?, ?)",
            );
            tx.execute(
                &ins_snap,
                &[
                    SqlParam::Int64(new_snap),
                    now_param,
                    SqlParam::Int64(cur_schema_ver),
                    SqlParam::Int64(next_cat_id),
                    SqlParam::Int64(next_file_id + 1),
                ],
            )
            .await?;

            let ins_changes = dialect.render_sql(
                "INSERT INTO ducklake_snapshot_changes(snapshot_id, changes_made) VALUES (?, ?)",
            );
            tx.execute(
                &ins_changes,
                &[
                    SqlParam::Int64(new_snap),
                    SqlParam::Text(format!("deleted_from_table:{}", self.table_id)),
                ],
            )
            .await?;

            let ins_del = dialect.render_sql(
                "INSERT INTO ducklake_delete_file(\
                 delete_file_id, table_id, begin_snapshot, end_snapshot, data_file_id, \
                 path, path_is_relative, format, delete_count, file_size_bytes, footer_size, encryption_key) \
                 VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, NULL)",
            );
            tx.execute(
                &ins_del,
                &[
                    SqlParam::Int64(del_file_id),
                    SqlParam::Int64(self.table_id),
                    SqlParam::Int64(new_snap),
                    SqlParam::Int64(data_file_id),
                    SqlParam::Text(delete_file_path),
                    SqlParam::Bool(path_is_relative),
                    SqlParam::Text("parquet".to_string()),
                    SqlParam::Int64(delete_count as i64),
                    SqlParam::Int64(file_size_bytes as i64),
                ],
            )
            .await?;
            Ok(new_snap)
        }
        .await;

        let new_snap = match res {
            Ok(s) => {
                tx.commit().await?;
                s
            }
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };
        let snaps = self.refresh_snapshots().await?;
        snaps
            .into_iter()
            .find(|s| s.snapshot_id == new_snap)
            .ok_or_else(|| LakeError::Catalog("committed delete snapshot missing".to_string()))
    }

    /// Commit an append using an explicit expected base snapshot ID (used to enforce optimistic
    /// concurrency when concurrent writers race on `ducklake_snapshot(snapshot_id)`).
    pub async fn append_batches_at_base_snapshot(
        &self,
        expected_base_snapshot: Option<i64>,
        batches: Vec<RecordBatch>,
    ) -> Result<TableSnapshot, LakeError> {
        self.append_batches_at_base_snapshot_with_options(
            expected_base_snapshot,
            batches,
            ParquetWriteOptions::default(),
        )
        .await
    }

    /// Variant of [`Self::append_batches_at_base_snapshot`] accepting explicit [`ParquetWriteOptions`].
    pub async fn append_batches_at_base_snapshot_with_options(
        &self,
        expected_base_snapshot: Option<i64>,
        batches: Vec<RecordBatch>,
        mut opts: ParquetWriteOptions,
    ) -> Result<TableSnapshot, LakeError> {
        let batches = normalize_batches_for_schema(&self.schema, &batches)?;
        let total_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        if total_rows > 0 && total_rows <= self.config.data_inlining_row_limit {
            return self
                .append_inlined_batches(expected_base_snapshot, &batches)
                .await;
        }

        let rel_path = format!("{}{}.parquet", self.table_path, uuid::Uuid::new_v4());
        let storage_key = self.resolve_object_key(&rel_path, true)?;
        opts.field_ids = self
            .column_ids
            .iter()
            .map(|(cid, name)| (name.clone(), *cid as i32))
            .collect();
        let written =
            write_parquet_to_storage(&self.store, &storage_key, &self.schema, &batches, &opts)
                .await?;

        match self
            .commit_parquet_file_with_base(
                expected_base_snapshot,
                rel_path,
                true,
                written.record_count,
                written.file_size_bytes,
                &written.column_stats,
                &[],
                "insert",
            )
            .await
        {
            Ok(snap) => Ok(snap),
            Err(err) => {
                let _ = self.store.delete(&storage_key).await;
                Err(err)
            }
        }
    }

    /// Commit external existing Parquet data & position-delete files without copying any bytes
    /// (used by zero-copy Iceberg -> DuckLake projection).
    ///
    /// Each delete-file entry specifies `(path, delete_count, file_size_bytes, target_data_indices)`
    /// scoping the delete file strictly to the matching data files in `data_files`.
    /// When `replace_existing` is `true`, all previously active data files, delete files, and
    /// inlined rows for this table are atomically retired at the new snapshot.
    pub async fn register_external_files(
        &self,
        data_files: Vec<(String, u64, u64, Vec<ColumnStats>)>,
        delete_files: Vec<(String, u64, u64, Vec<usize>)>,
        replace_existing: bool,
    ) -> Result<TableSnapshot, LakeError> {
        let dialect = self.backend.dialect();
        let mut tx = self.backend.begin().await?;
        let res = async {
            let (cur_snap, cur_schema_ver, next_cat_id, mut next_file_id) =
                read_latest_snapshot_full(&mut *tx, dialect).await?;
            let new_snap = cur_snap + 1;
            let now_param = snapshot_time_param(dialect, chrono::Utc::now());

            let total_del_links: usize = delete_files.iter().map(|(_, _, _, idxs)| idxs.len()).sum();
            let total_new_files = (data_files.len() + total_del_links) as i64;
            let ins_snap = dialect.render_sql(
                "INSERT INTO ducklake_snapshot(snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) \
                 VALUES (?, ?, ?, ?, ?)",
            );
            tx.execute(
                &ins_snap,
                &[
                    SqlParam::Int64(new_snap),
                    now_param,
                    SqlParam::Int64(cur_schema_ver),
                    SqlParam::Int64(next_cat_id),
                    SqlParam::Int64(next_file_id + total_new_files.max(1)),
                ],
            )
            .await?;

            let ins_changes = dialect.render_sql(
                "INSERT INTO ducklake_snapshot_changes(snapshot_id, changes_made) VALUES (?, ?)",
            );
            tx.execute(
                &ins_changes,
                &[
                    SqlParam::Int64(new_snap),
                    SqlParam::Text(format!("projected_from_iceberg:{}", self.table_id)),
                ],
            )
            .await?;

            let mut row_id_cursor = if replace_existing {
                let retire_df = dialect.render_sql(
                    "UPDATE ducklake_data_file SET end_snapshot = ? \
                     WHERE table_id = ? AND end_snapshot IS NULL",
                );
                tx.execute(
                    &retire_df,
                    &[SqlParam::Int64(new_snap), SqlParam::Int64(self.table_id)],
                )
                .await?;
                let retire_del = dialect.render_sql(
                    "UPDATE ducklake_delete_file SET end_snapshot = ? \
                     WHERE table_id = ? AND end_snapshot IS NULL",
                );
                tx.execute(
                    &retire_del,
                    &[SqlParam::Int64(new_snap), SqlParam::Int64(self.table_id)],
                )
                .await?;
                let inlined_tables = self.query_inlined_table_names(&mut *tx).await?;
                for tbl_name in &inlined_tables {
                    validate_sql_identifier(tbl_name)?;
                    let upd = dialect.render_sql(&format!(
                        "UPDATE {} SET end_snapshot = ? WHERE end_snapshot IS NULL",
                        dialect.quote_ident(tbl_name)
                    ));
                    tx.execute(&upd, &[SqlParam::Int64(new_snap)]).await?;
                }
                0_i64
            } else {
                self.next_row_id_start_in_tx(&mut *tx).await?
            };

            let ins_df = dialect.render_sql(
                "INSERT INTO ducklake_data_file(\
                 data_file_id, table_id, begin_snapshot, end_snapshot, file_order, \
                 path, path_is_relative, file_format, record_count, file_size_bytes, footer_size, \
                 row_id_start, partition_id, encryption_key, partial_file_info, mapping_id) \
                 VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, ?, NULL, NULL, NULL, NULL)",
            );
            let ins_stats = dialect.render_sql(
                "INSERT INTO ducklake_file_column_stats(\
                 data_file_id, table_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            );

            let mut registered_df_ids = Vec::with_capacity(data_files.len());
            for (order, (path, record_count, file_size_bytes, col_stats)) in
                data_files.into_iter().enumerate()
            {
                let df_id = next_file_id;
                next_file_id += 1;
                let file_row_start = row_id_cursor;
                row_id_cursor = row_id_cursor.saturating_add(record_count as i64);
                tx.execute(
                    &ins_df,
                    &[
                        SqlParam::Int64(df_id),
                        SqlParam::Int64(self.table_id),
                        SqlParam::Int64(new_snap),
                        SqlParam::Int64(order as i64),
                        SqlParam::Text(path),
                        SqlParam::Bool(false),
                        SqlParam::Text("parquet".to_string()),
                        SqlParam::Int64(record_count as i64),
                        SqlParam::Int64(file_size_bytes as i64),
                        SqlParam::Int64(file_row_start),
                    ],
                )
                .await?;
                for st in &col_stats {
                    let col_id = self
                        .column_ids
                        .iter()
                        .find(|(_, name)| name == &st.column_name)
                        .map_or(i64::from(st.field_id), |(cid, _)| *cid);
                    let val_p = st
                        .value_count
                        .map_or(SqlParam::Null, |v| SqlParam::Int64(v as i64));
                    let null_p = st
                        .null_count
                        .map_or(SqlParam::Null, |v| SqlParam::Int64(v as i64));
                    let min_p = st
                        .lower_bound
                        .as_ref()
                        .map_or(SqlParam::Null, |v| SqlParam::Text(scalar_to_stat_string(v)));
                    let max_p = st
                        .upper_bound
                        .as_ref()
                        .map_or(SqlParam::Null, |v| SqlParam::Text(scalar_to_stat_string(v)));
                    let nan_p = st
                        .nan_count
                        .map_or(SqlParam::Null, |c| SqlParam::Bool(c > 0));
                    tx.execute(
                        &ins_stats,
                        &[
                            SqlParam::Int64(df_id),
                            SqlParam::Int64(self.table_id),
                            SqlParam::Int64(col_id),
                            SqlParam::Int64(st.column_size_bytes as i64),
                            val_p,
                            null_p,
                            min_p,
                            max_p,
                            nan_p,
                        ],
                    )
                    .await?;
                }
                registered_df_ids.push(df_id);
            }

            if !delete_files.is_empty() && !registered_df_ids.is_empty() {
                let ins_del = dialect.render_sql(
                    "INSERT INTO ducklake_delete_file(\
                     delete_file_id, table_id, begin_snapshot, end_snapshot, data_file_id, \
                     path, path_is_relative, format, delete_count, file_size_bytes, footer_size, encryption_key) \
                     VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, NULL)",
                );
                for (del_path, del_count, del_size, target_indices) in delete_files {
                    for idx in target_indices {
                        let Some(&df_id) = registered_df_ids.get(idx) else {
                            continue;
                        };
                        let del_id = next_file_id;
                        next_file_id += 1;
                        tx.execute(
                            &ins_del,
                            &[
                                SqlParam::Int64(del_id),
                                SqlParam::Int64(self.table_id),
                                SqlParam::Int64(new_snap),
                                SqlParam::Int64(df_id),
                                SqlParam::Text(del_path.clone()),
                                SqlParam::Bool(false),
                                SqlParam::Text("parquet".to_string()),
                                SqlParam::Int64(del_count as i64),
                                SqlParam::Int64(del_size as i64),
                            ],
                        )
                        .await?;
                    }
                }
            }
            Ok(new_snap)
        }
        .await;

        let new_snap = match res {
            Ok(s) => {
                tx.commit().await?;
                s
            }
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };
        let snaps = self.refresh_snapshots().await?;
        snaps
            .into_iter()
            .find(|s| s.snapshot_id == new_snap)
            .ok_or_else(|| LakeError::Catalog("committed projection snapshot missing".to_string()))
    }

    async fn next_row_id_start_in_tx(
        &self,
        tx: &mut dyn DuckLakeSqlTransaction,
    ) -> Result<i64, LakeError> {
        let dialect = self.backend.dialect();
        let sql = dialect.render_sql(
            "SELECT COALESCE(MAX(row_id_start + record_count), 0) \
             FROM ducklake_data_file WHERE table_id = ? AND end_snapshot IS NULL",
        );
        let rows = tx.query(&sql, &[SqlParam::Int64(self.table_id)]).await?;
        Ok(rows
            .first()
            .and_then(|r| r.get(0))
            .and_then(SqlParam::as_i64)
            .unwrap_or(0)
            .max(0))
    }

    async fn append_inlined_batches(
        &self,
        expected_base_snapshot: Option<i64>,
        batches: &[RecordBatch],
    ) -> Result<TableSnapshot, LakeError> {
        validate_batches_against_schema(&self.schema, batches)?;
        for field in self.schema.fields() {
            validate_sql_identifier(field.name())?;
        }
        let dialect = self.backend.dialect();
        let inlined_name = ducklake_inlined_table_name(self.table_id, self.schema_version);
        let ddl =
            create_inlined_table_ddl(dialect, self.table_id, self.schema_version, &self.schema)?;

        // Ensure the inlined data table exists BEFORE starting the snapshot transaction so
        // dialects with implicit DDL commit (MySQL, Oracle) never commit an orphan snapshot header.
        {
            let mut ddl_tx = self.backend.begin().await?;
            let ddl_res = async {
                let check_reg = dialect.render_sql(
                    "SELECT COUNT(*) FROM ducklake_inlined_data_tables \
                     WHERE table_id = ? AND table_name = ?",
                );
                let reg_rows = ddl_tx
                    .query(
                        &check_reg,
                        &[
                            SqlParam::Int64(self.table_id),
                            SqlParam::Text(inlined_name.clone()),
                        ],
                    )
                    .await?;
                let is_reg = reg_rows
                    .first()
                    .and_then(|r| r.get(0))
                    .and_then(SqlParam::as_i64)
                    .unwrap_or(0)
                    > 0;
                if !is_reg {
                    if let Err(err) = ddl_tx.execute(&ddl, &[]).await
                        && !(dialect == DuckLakeSqlDialect::Oracle && is_oracle_already_exists(&err))
                    {
                        return Err(err);
                    }
                    let ins_reg = dialect.render_sql(
                        "INSERT INTO ducklake_inlined_data_tables(table_id, table_name, schema_version) \
                         VALUES (?, ?, ?)",
                    );
                    ddl_tx
                        .execute(
                            &ins_reg,
                            &[
                                SqlParam::Int64(self.table_id),
                                SqlParam::Text(inlined_name.clone()),
                                SqlParam::Int64(self.schema_version),
                            ],
                        )
                        .await?;
                }
                Ok(())
            }
            .await;
            match ddl_res {
                Ok(()) => ddl_tx.commit().await?,
                Err(err) => {
                    let _ = ddl_tx.rollback().await;
                    return Err(err);
                }
            }
        }

        let mut tx = self.backend.begin().await?;
        let res = async {
            let (cur_snap, cur_schema_ver, next_cat_id, next_file_id) =
                read_latest_snapshot_full(&mut *tx, dialect).await?;
            let target_snap = match expected_base_snapshot {
                Some(base) => base + 1,
                None => cur_snap + 1,
            };
            let now_param = snapshot_time_param(dialect, chrono::Utc::now());

            let ins_snap = dialect.render_sql(
                "INSERT INTO ducklake_snapshot(snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) \
                 VALUES (?, ?, ?, ?, ?)",
            );
            tx.execute(
                &ins_snap,
                &[
                    SqlParam::Int64(target_snap),
                    now_param,
                    SqlParam::Int64(cur_schema_ver),
                    SqlParam::Int64(next_cat_id),
                    SqlParam::Int64(next_file_id),
                ],
            )
            .await?;

            let ins_changes = dialect.render_sql(
                "INSERT INTO ducklake_snapshot_changes(snapshot_id, changes_made) VALUES (?, ?)",
            );
            tx.execute(
                &ins_changes,
                &[
                    SqlParam::Int64(target_snap),
                    SqlParam::Text(format!("inlined_insert_into_table:{}", self.table_id)),
                ],
            )
            .await?;

            let max_row_sql = format!(
                "SELECT COALESCE(MAX(row_id), -1) FROM {}",
                dialect.quote_ident(&inlined_name)
            );
            let max_rows = tx.query(&max_row_sql, &[]).await?;
            let mut next_row_id = max_rows
                .first()
                .and_then(|r| r.get(0))
                .and_then(SqlParam::as_i64)
                .unwrap_or(-1)
                + 1;

            let mut col_names = vec![
                "row_id".to_string(),
                "begin_snapshot".to_string(),
                "end_snapshot".to_string(),
            ];
            for field in self.schema.fields() {
                col_names.push(dialect.quote_ident(field.name()));
            }
            let placeholders = vec!["?"; col_names.len()].join(", ");
            let insert_sql = dialect.render_sql(&format!(
                "INSERT INTO {} ({}) VALUES ({placeholders})",
                dialect.quote_ident(&inlined_name),
                col_names.join(", ")
            ));

            for batch in batches {
                for row_idx in 0..batch.num_rows() {
                    let mut params = Vec::with_capacity(col_names.len());
                    params.push(SqlParam::Int64(next_row_id));
                    params.push(SqlParam::Int64(target_snap));
                    params.push(SqlParam::Null);
                    for col_idx in 0..self.schema.fields().len() {
                        params.push(arrow_cell_to_sql_param(
                            batch.column(col_idx).as_ref(),
                            row_idx,
                        )?);
                    }
                    tx.execute(&insert_sql, &params).await?;
                    next_row_id += 1;
                }
            }
            Ok(target_snap)
        }
        .await;

        let target_snap = match res {
            Ok(s) => {
                tx.commit().await?;
                s
            }
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };
        let snaps = self.refresh_snapshots().await?;
        snaps
            .into_iter()
            .find(|s| s.snapshot_id == target_snap)
            .ok_or_else(|| LakeError::Catalog("committed inlined snapshot missing".to_string()))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "internal atomic Parquet commit helper"
    )]
    async fn commit_parquet_file_with_base(
        &self,
        expected_base_snapshot: Option<i64>,
        rel_path: String,
        path_is_relative: bool,
        record_count: u64,
        file_size_bytes: u64,
        column_stats: &[ColumnStats],
        flush_inlined_tables: &[String],
        op_name: &str,
    ) -> Result<TableSnapshot, LakeError> {
        let dialect = self.backend.dialect();
        let mut tx = self.backend.begin().await?;
        let res = async {
            let (cur_snap, cur_schema_ver, next_cat_id, next_file_id) =
                read_latest_snapshot_full(&mut *tx, dialect).await?;
            let target_snap = match expected_base_snapshot {
                Some(base) => base + 1,
                None => cur_snap + 1,
            };
            let now_param = snapshot_time_param(dialect, chrono::Utc::now());

            let ins_snap = dialect.render_sql(
                "INSERT INTO ducklake_snapshot(snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) \
                 VALUES (?, ?, ?, ?, ?)",
            );
            tx.execute(
                &ins_snap,
                &[
                    SqlParam::Int64(target_snap),
                    now_param,
                    SqlParam::Int64(cur_schema_ver),
                    SqlParam::Int64(next_cat_id),
                    SqlParam::Int64(next_file_id + 1),
                ],
            )
            .await?;

            let ins_changes = dialect.render_sql(
                "INSERT INTO ducklake_snapshot_changes(snapshot_id, changes_made) VALUES (?, ?)",
            );
            tx.execute(
                &ins_changes,
                &[
                    SqlParam::Int64(target_snap),
                    SqlParam::Text(format!("{op_name}_table:{}", self.table_id)),
                ],
            )
            .await?;

            let row_id_start = self.next_row_id_start_in_tx(&mut *tx).await?;
            let ins_df = dialect.render_sql(
                "INSERT INTO ducklake_data_file(\
                 data_file_id, table_id, begin_snapshot, end_snapshot, file_order, \
                 path, path_is_relative, file_format, record_count, file_size_bytes, footer_size, \
                 row_id_start, partition_id, encryption_key, partial_file_info, mapping_id) \
                 VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, ?, NULL, NULL, NULL, NULL)",
            );
            tx.execute(
                &ins_df,
                &[
                    SqlParam::Int64(next_file_id),
                    SqlParam::Int64(self.table_id),
                    SqlParam::Int64(target_snap),
                    SqlParam::Int64(next_file_id),
                    SqlParam::Text(rel_path),
                    SqlParam::Bool(path_is_relative),
                    SqlParam::Text("parquet".to_string()),
                    SqlParam::Int64(record_count as i64),
                    SqlParam::Int64(file_size_bytes as i64),
                    SqlParam::Int64(row_id_start),
                ],
            )
            .await?;

            let ins_stats = dialect.render_sql(
                "INSERT INTO ducklake_file_column_stats(\
                 data_file_id, table_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            );
            for st in column_stats {
                let col_id = self
                    .column_ids
                    .iter()
                    .find(|(_, name)| name == &st.column_name)
                    .map_or(i64::from(st.field_id), |(cid, _)| *cid);
                let val_p = st
                    .value_count
                    .map_or(SqlParam::Null, |v| SqlParam::Int64(v as i64));
                let null_p = st
                    .null_count
                    .map_or(SqlParam::Null, |v| SqlParam::Int64(v as i64));
                let min_p = st
                    .lower_bound
                    .as_ref()
                    .map_or(SqlParam::Null, |v| SqlParam::Text(scalar_to_stat_string(v)));
                let max_p = st
                    .upper_bound
                    .as_ref()
                    .map_or(SqlParam::Null, |v| SqlParam::Text(scalar_to_stat_string(v)));
                let nan_p = st
                    .nan_count
                    .map_or(SqlParam::Null, |c| SqlParam::Bool(c > 0));
                tx.execute(
                    &ins_stats,
                    &[
                        SqlParam::Int64(next_file_id),
                        SqlParam::Int64(self.table_id),
                        SqlParam::Int64(col_id),
                        SqlParam::Int64(st.column_size_bytes as i64),
                        val_p,
                        null_p,
                        min_p,
                        max_p,
                        nan_p,
                    ],
                )
                .await?;
            }

            for tbl_name in flush_inlined_tables {
                validate_sql_identifier(tbl_name)?;
                let upd = dialect.render_sql(&format!(
                    "UPDATE {} SET end_snapshot = ? WHERE end_snapshot IS NULL",
                    dialect.quote_ident(tbl_name)
                ));
                tx.execute(&upd, &[SqlParam::Int64(target_snap)]).await?;
            }
            Ok(target_snap)
        }
        .await;

        let target_snap = match res {
            Ok(s) => {
                tx.commit().await?;
                s
            }
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };
        let snaps = self.refresh_snapshots().await?;
        snaps
            .into_iter()
            .find(|s| s.snapshot_id == target_snap)
            .ok_or_else(|| LakeError::Catalog("committed Parquet snapshot missing".to_string()))
    }
}

#[async_trait]
impl LakeTable for DuckLakeTable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn identifier(&self) -> &TableIdentifier {
        &self.identifier
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn current_snapshot(&self) -> Option<TableSnapshot> {
        self.cached_snapshots
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .last()
            .cloned()
    }

    fn snapshots(&self) -> Vec<TableSnapshot> {
        self.cached_snapshots
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    async fn plan_scan(&self, request: &ScanRequest) -> Result<ScanPlan, LakeError> {
        let target_snap = self
            .resolve_target_snapshot_id(request.snapshot_id, request.as_of_timestamp_ms)
            .await?;

        let mut tx = self.backend.begin().await?;
        let scan_meta = async {
            let (data_files, delete_files) =
                self.query_active_files_in_tx(&mut *tx, target_snap).await?;
            let inlined_batches = self
                .read_inlined_batches_in_tx(&mut *tx, target_snap)
                .await?;
            Ok((data_files, delete_files, inlined_batches))
        }
        .await;
        let (data_files, delete_files, inlined_batches) = match scan_meta {
            Ok(v) => {
                tx.commit().await?;
                v
            }
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };

        let mut deletes_by_df: HashMap<i64, Vec<String>> = HashMap::new();
        for del in delete_files {
            let key = self.resolve_object_key(&del.path, del.path_is_relative)?;
            deletes_by_df.entry(del.data_file_id).or_default().push(key);
        }

        let mut entries = Vec::with_capacity(data_files.len());
        for df in data_files {
            let key = self.resolve_object_key(&df.path, df.path_is_relative)?;
            let del_paths = deletes_by_df.remove(&df.data_file_id).unwrap_or_default();
            entries.push(DataFileEntry {
                path: key,
                file_size_bytes: df.file_size_bytes,
                record_count: df.record_count,
                partition_values: HashMap::new(),
                column_stats: df.column_stats,
                delete_files: del_paths,
            });
        }

        let pruned: Vec<DataFileEntry> = prune_data_files(&entries, request.filter.as_ref())
            .into_iter()
            .cloned()
            .collect();

        Ok(ScanPlan {
            store: Arc::clone(&self.store),
            schema: Arc::clone(&self.schema),
            files: pruned,
            inlined_batches,
            columns: request.columns.clone(),
            filter: request.filter.clone(),
            batch_size: request.batch_size,
            limit: request.limit,
        })
    }

    async fn append_batches(&self, batches: Vec<RecordBatch>) -> Result<TableSnapshot, LakeError> {
        self.append_batches_at_base_snapshot(None, batches).await
    }

    async fn append_batches_with_options(
        &self,
        batches: Vec<RecordBatch>,
        options: ParquetWriteOptions,
    ) -> Result<TableSnapshot, LakeError> {
        self.append_batches_at_base_snapshot_with_options(None, batches, options)
            .await
    }
}

fn normalize_batches_for_schema(
    expected: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<Vec<RecordBatch>, LakeError> {
    let mut normalized = Vec::with_capacity(batches.len());
    for batch in batches {
        let actual = batch.schema();
        if actual.fields().len() != expected.fields().len() {
            return Err(LakeError::InvalidSchema(format!(
                "batch has {} columns, expected {} for DuckLake table",
                actual.fields().len(),
                expected.fields().len()
            )));
        }
        let mut needs_rebuild = false;
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(expected.fields().len());
        for (col_idx, (exp, act)) in expected
            .fields()
            .iter()
            .zip(actual.fields().iter())
            .enumerate()
        {
            let col = batch.column(col_idx);
            if exp.data_type() == act.data_type() {
                columns.push(Arc::clone(col));
                continue;
            }
            needs_rebuild = true;
            match (exp.data_type(), act.data_type()) {
                (DataType::Utf8, DataType::LargeUtf8) => {
                    let src = col.as_string::<i64>();
                    let total_bytes: usize = (0..src.len())
                        .filter(|&i| !src.is_null(i))
                        .map(|i| src.value(i).len())
                        .sum();
                    if total_bytes > i32::MAX as usize {
                        return Err(LakeError::InvalidSchema(format!(
                            "column '{}' LargeUtf8 payload ({total_bytes} bytes) exceeds Utf8 i32 offset limit",
                            act.name()
                        )));
                    }
                    let mut b = StringBuilder::with_capacity(src.len(), total_bytes);
                    for i in 0..src.len() {
                        if src.is_null(i) {
                            b.append_null();
                        } else {
                            b.append_value(src.value(i));
                        }
                    }
                    columns.push(Arc::new(b.finish()));
                }
                (DataType::LargeUtf8, DataType::Utf8) => {
                    let src = col.as_string::<i32>();
                    let total_bytes: usize = (0..src.len())
                        .filter(|&i| !src.is_null(i))
                        .map(|i| src.value(i).len())
                        .sum();
                    let mut b = LargeStringBuilder::with_capacity(src.len(), total_bytes);
                    for i in 0..src.len() {
                        if src.is_null(i) {
                            b.append_null();
                        } else {
                            b.append_value(src.value(i));
                        }
                    }
                    columns.push(Arc::new(b.finish()));
                }
                (DataType::Binary, DataType::LargeBinary) => {
                    let src = col.as_binary::<i64>();
                    let total_bytes: usize = (0..src.len())
                        .filter(|&i| !src.is_null(i))
                        .map(|i| src.value(i).len())
                        .sum();
                    if total_bytes > i32::MAX as usize {
                        return Err(LakeError::InvalidSchema(format!(
                            "column '{}' LargeBinary payload ({total_bytes} bytes) exceeds Binary i32 offset limit",
                            act.name()
                        )));
                    }
                    let mut b = BinaryBuilder::with_capacity(src.len(), total_bytes);
                    for i in 0..src.len() {
                        if src.is_null(i) {
                            b.append_null();
                        } else {
                            b.append_value(src.value(i));
                        }
                    }
                    columns.push(Arc::new(b.finish()));
                }
                (DataType::LargeBinary, DataType::Binary) => {
                    let src = col.as_binary::<i32>();
                    let total_bytes: usize = (0..src.len())
                        .filter(|&i| !src.is_null(i))
                        .map(|i| src.value(i).len())
                        .sum();
                    let mut b = LargeBinaryBuilder::with_capacity(src.len(), total_bytes);
                    for i in 0..src.len() {
                        if src.is_null(i) {
                            b.append_null();
                        } else {
                            b.append_value(src.value(i));
                        }
                    }
                    columns.push(Arc::new(b.finish()));
                }
                _ => {
                    return Err(LakeError::InvalidSchema(format!(
                        "column '{}' has type {:?}, expected {:?}",
                        act.name(),
                        act.data_type(),
                        exp.data_type()
                    )));
                }
            }
        }
        if needs_rebuild {
            normalized.push(
                RecordBatch::try_new(Arc::clone(expected), columns).map_err(LakeError::from)?,
            );
        } else {
            normalized.push(batch.clone());
        }
    }
    Ok(normalized)
}

fn validate_batches_against_schema(
    expected: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<(), LakeError> {
    let _ = normalize_batches_for_schema(expected, batches)?;
    Ok(())
}

fn strip_storage_scheme(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Ok(parsed) = url::Url::parse(trimmed) {
        if parsed.scheme() == "file" || parsed.scheme() == "local" {
            return String::new();
        }
        return parsed.path().trim_start_matches('/').to_string();
    }
    trimmed.trim_start_matches('/').to_string()
}

fn arrow_cell_to_sql_param(array: &dyn Array, row: usize) -> Result<SqlParam, LakeError> {
    if array.is_null(row) {
        return Ok(SqlParam::Null);
    }
    match array.data_type() {
        DataType::Boolean => Ok(SqlParam::Bool(array.as_boolean().value(row))),
        DataType::Int32 => Ok(SqlParam::Int64(i64::from(
            array.as_primitive::<Int32Type>().value(row),
        ))),
        DataType::Int64 => Ok(SqlParam::Int64(
            array.as_primitive::<Int64Type>().value(row),
        )),
        DataType::Float32 => Ok(SqlParam::Float64(f64::from(
            array.as_primitive::<Float32Type>().value(row),
        ))),
        DataType::Float64 => Ok(SqlParam::Float64(
            array.as_primitive::<Float64Type>().value(row),
        )),
        DataType::Decimal128(_, _) => Ok(SqlParam::Text(
            array
                .as_primitive::<Decimal128Type>()
                .value(row)
                .to_string(),
        )),
        DataType::Utf8 => Ok(SqlParam::Text(
            array.as_string::<i32>().value(row).to_string(),
        )),
        DataType::LargeUtf8 => Ok(SqlParam::Text(
            array.as_string::<i64>().value(row).to_string(),
        )),
        DataType::Binary => Ok(SqlParam::Bytes(
            array.as_binary::<i32>().value(row).to_vec(),
        )),
        DataType::LargeBinary => Ok(SqlParam::Bytes(
            array.as_binary::<i64>().value(row).to_vec(),
        )),
        DataType::FixedSizeBinary(_) => Ok(SqlParam::Bytes(
            array.as_fixed_size_binary().value(row).to_vec(),
        )),
        DataType::Date32 => Ok(SqlParam::Int64(i64::from(
            array.as_primitive::<Date32Type>().value(row),
        ))),
        DataType::Time64(TimeUnit::Microsecond) => Ok(SqlParam::Int64(
            array.as_primitive::<Time64MicrosecondType>().value(row),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(SqlParam::Int64(
            array.as_primitive::<TimestampMicrosecondType>().value(row),
        )),
        other => Err(LakeError::Unsupported(format!(
            "cannot inline Arrow data type {other:?} in DuckLake SQL catalog"
        ))),
    }
}

fn sql_rows_to_record_batch(schema: &SchemaRef, rows: &[SqlRow]) -> Result<RecordBatch, LakeError> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let array: ArrayRef = match field.data_type() {
            DataType::Boolean => {
                let mut b = BooleanBuilder::with_capacity(rows.len());
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_bool().unwrap_or(false)),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Int32 => {
                let mut b = Int32Builder::with_capacity(rows.len());
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_i64().unwrap_or(0) as i32),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Int64 => {
                let mut b = Int64Builder::with_capacity(rows.len());
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_i64().unwrap_or(0)),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Float32 => {
                let mut b = Float32Builder::with_capacity(rows.len());
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_f64().unwrap_or(0.0) as f32),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Float64 => {
                let mut b = Float64Builder::with_capacity(rows.len());
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_f64().unwrap_or(0.0)),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Decimal128(p, s) => {
                let mut b = Decimal128Builder::with_capacity(rows.len())
                    .with_precision_and_scale(*p, *s)?;
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(SqlParam::Text(txt)) => {
                            let val = txt.parse::<i128>().map_err(|_| {
                                LakeError::Catalog(format!("invalid inlined decimal '{txt}'"))
                            })?;
                            b.append_value(val);
                        }
                        Some(v) => b.append_value(i128::from(v.as_i64().unwrap_or(0))),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Utf8 => {
                let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 16);
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(SqlParam::Text(s)) => b.append_value(s),
                        Some(SqlParam::Int64(v)) => b.append_value(v.to_string()),
                        Some(SqlParam::Float64(v)) => b.append_value(v.to_string()),
                        Some(SqlParam::Bool(v)) => b.append_value(v.to_string()),
                        Some(SqlParam::Bytes(bytes)) => {
                            b.append_value(String::from_utf8_lossy(bytes).as_ref())
                        }
                        Some(SqlParam::TimestampMicros(us)) => b.append_value(us.to_string()),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::LargeUtf8 => {
                let mut b = LargeStringBuilder::with_capacity(rows.len(), rows.len() * 16);
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(SqlParam::Text(s)) => b.append_value(s),
                        Some(SqlParam::Int64(v)) => b.append_value(v.to_string()),
                        Some(SqlParam::Float64(v)) => b.append_value(v.to_string()),
                        Some(SqlParam::Bool(v)) => b.append_value(v.to_string()),
                        Some(SqlParam::Bytes(bytes)) => {
                            b.append_value(String::from_utf8_lossy(bytes).as_ref())
                        }
                        Some(SqlParam::TimestampMicros(us)) => b.append_value(us.to_string()),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Binary => {
                let mut b = BinaryBuilder::with_capacity(rows.len(), rows.len() * 16);
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_bytes().unwrap_or(&[])),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::LargeBinary => {
                let mut b = LargeBinaryBuilder::with_capacity(rows.len(), rows.len() * 16);
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_bytes().unwrap_or(&[])),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::FixedSizeBinary(len) => {
                let mut b = FixedSizeBinaryBuilder::with_capacity(rows.len(), *len);
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => {
                            let bytes = v.as_bytes().unwrap_or(&[]);
                            b.append_value(bytes)?;
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Date32 => {
                let mut b = Date32Builder::with_capacity(rows.len());
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_i64().unwrap_or(0) as i32),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                let mut b = Time64MicrosecondBuilder::with_capacity(rows.len());
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_i64().unwrap_or(0)),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Timestamp(TimeUnit::Microsecond, tz) => {
                let mut b = TimestampMicrosecondBuilder::with_capacity(rows.len())
                    .with_timezone_opt(tz.clone());
                for r in rows {
                    match r.get(col_idx) {
                        Some(SqlParam::Null) | None => b.append_null(),
                        Some(v) => b.append_value(v.as_i64().unwrap_or(0)),
                    }
                }
                Arc::new(b.finish())
            }
            other => {
                return Err(LakeError::Unsupported(format!(
                    "cannot decode inlined DuckLake column of Arrow type {other:?}"
                )));
            }
        };
        columns.push(array);
    }
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(LakeError::from)
}
