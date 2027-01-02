//! DuckLake [`LakeCatalog`] implementation backed by [`DuckLakeSqlBackend`] and `vertebra-storage`.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use vertebra_storage::store::ObjectStoreEngine;

use crate::catalog::{LakeCatalog, LakeTable, PartitionSpec, TableIdentifier};
use crate::ducklake::schema::{
    DUCKLAKE_SPEC_VERSION, arrow_type_to_ducklake, ducklake_columns_to_arrow_schema,
    init_catalog_ddl, validate_sql_identifier,
};
use crate::ducklake::sql_backend::{
    DuckLakeSqlBackend, DuckLakeSqlDialect, SqlParam, is_oracle_already_exists, snapshot_time_param,
};
use crate::ducklake::table::DuckLakeTable;
use crate::error::LakeError;

/// Configuration for [`DuckLakeCatalog`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DuckLakeCatalogConfig {
    /// Root path or URI where Parquet data and delete files are stored.
    pub data_path: String,
    /// Maximum batch row count written directly to SQL inlined tables instead of Parquet (`0` disables inlining).
    pub data_inlining_row_limit: u64,
}

impl Default for DuckLakeCatalogConfig {
    fn default() -> Self {
        Self {
            data_path: "ducklake_data".to_string(),
            data_inlining_row_limit: 0,
        }
    }
}

/// DuckLake catalog managing ACID SQL metadata and `vertebra-storage` Parquet data files.
pub struct DuckLakeCatalog {
    backend: Arc<dyn DuckLakeSqlBackend>,
    store: Arc<ObjectStoreEngine>,
    config: DuckLakeCatalogConfig,
}

impl DuckLakeCatalog {
    /// Construct a [`DuckLakeCatalog`] and ensure all standard `ducklake_*` metadata tables exist.
    pub async fn new(
        backend: Arc<dyn DuckLakeSqlBackend>,
        store: Arc<ObjectStoreEngine>,
        config: DuckLakeCatalogConfig,
    ) -> Result<Self, LakeError> {
        let catalog = Self {
            backend,
            store,
            config,
        };
        catalog.initialize().await?;
        Ok(catalog)
    }

    /// Return the SQL catalog backend.
    #[must_use]
    pub fn backend(&self) -> &Arc<dyn DuckLakeSqlBackend> {
        &self.backend
    }

    /// Return the underlying [`ObjectStoreEngine`].
    #[must_use]
    pub fn store(&self) -> &Arc<ObjectStoreEngine> {
        &self.store
    }

    /// Return the catalog configuration.
    #[must_use]
    pub fn config(&self) -> &DuckLakeCatalogConfig {
        &self.config
    }

    async fn initialize(&self) -> Result<(), LakeError> {
        let dialect = self.backend.dialect();
        let mut tx = self.backend.begin().await?;
        let res: Result<(), LakeError> = async {
            for ddl in init_catalog_ddl(dialect) {
                if let Err(err) = tx.execute(&ddl, &[]).await {
                    if dialect == DuckLakeSqlDialect::Oracle && is_oracle_already_exists(&err) {
                        continue;
                    }
                    return Err(err);
                }
            }

            let snap_rows = tx
                .query("SELECT COUNT(*) FROM ducklake_snapshot", &[])
                .await?;
            let count = snap_rows
                .first()
                .and_then(|r| r.get(0))
                .and_then(SqlParam::as_i64)
                .unwrap_or(0);
            if count == 0 {
                let now_param = snapshot_time_param(dialect, chrono::Utc::now());
                let key_col = dialect.quote_ident("key");
                let val_col = dialect.quote_ident("value");
                let meta_sql = dialect.render_sql(&format!(
                    "INSERT INTO ducklake_metadata({key_col}, {val_col}, scope, scope_id) VALUES (?, ?, NULL, NULL)"
                ));
                tx.execute(
                    &meta_sql,
                    &[
                        SqlParam::Text("version".to_string()),
                        SqlParam::Text(DUCKLAKE_SPEC_VERSION.to_string()),
                    ],
                )
                .await?;
                tx.execute(
                    &meta_sql,
                    &[
                        SqlParam::Text("data_path".to_string()),
                        SqlParam::Text(self.config.data_path.clone()),
                    ],
                )
                .await?;

                let snap_sql = dialect.render_sql(
                    "INSERT INTO ducklake_snapshot(snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) \
                     VALUES (?, ?, ?, ?, ?)",
                );
                tx.execute(
                    &snap_sql,
                    &[
                        SqlParam::Int64(0),
                        now_param,
                        SqlParam::Int64(0),
                        SqlParam::Int64(2),
                        SqlParam::Int64(1),
                    ],
                )
                .await?;

                let schema_sql = dialect.render_sql(
                    "INSERT INTO ducklake_schema(schema_id, schema_uuid, begin_snapshot, end_snapshot, schema_name, path, path_is_relative) \
                     VALUES (?, ?, ?, NULL, ?, ?, ?)",
                );
                tx.execute(
                    &schema_sql,
                    &[
                        SqlParam::Int64(1),
                        SqlParam::Text(uuid::Uuid::new_v4().to_string()),
                        SqlParam::Int64(0),
                        SqlParam::Text("main".to_string()),
                        SqlParam::Text("main/".to_string()),
                        SqlParam::Bool(true),
                    ],
                )
                .await?;
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    fn resolve_schema_name(namespace: &[String]) -> Result<String, LakeError> {
        if namespace.is_empty() {
            return Ok("main".to_string());
        }
        let joined = namespace.join("_");
        validate_sql_identifier(&joined)?;
        Ok(joined)
    }

    /// Load a concrete [`DuckLakeTable`] handle.
    pub async fn load_ducklake_table(
        &self,
        id: &TableIdentifier,
    ) -> Result<Arc<DuckLakeTable>, LakeError> {
        let dialect = self.backend.dialect();
        let schema_name = Self::resolve_schema_name(&id.namespace)?;
        validate_sql_identifier(&id.name)?;

        let mut tx = self.backend.begin().await?;
        let loaded = async {
            let (latest_snap, schema_version) =
                read_latest_snapshot_state(&mut *tx, dialect).await?;

            let schema_sql = dialect.render_sql(
                "SELECT schema_id FROM ducklake_schema \
                 WHERE schema_name = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)",
            );
            let s_rows = tx
                .query(
                    &schema_sql,
                    &[
                        SqlParam::Text(schema_name.clone()),
                        SqlParam::Int64(latest_snap),
                        SqlParam::Int64(latest_snap),
                    ],
                )
                .await?;
            let Some(schema_id) = s_rows
                .first()
                .and_then(|r| r.get(0))
                .and_then(SqlParam::as_i64)
            else {
                return Err(LakeError::NotFound(format!(
                    "DuckLake namespace '{schema_name}' not found"
                )));
            };

            let table_sql = dialect.render_sql(
                "SELECT table_id, path, path_is_relative FROM ducklake_table \
                 WHERE schema_id = ? AND table_name = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)",
            );
            let t_rows = tx
                .query(
                    &table_sql,
                    &[
                        SqlParam::Int64(schema_id),
                        SqlParam::Text(id.name.clone()),
                        SqlParam::Int64(latest_snap),
                        SqlParam::Int64(latest_snap),
                    ],
                )
                .await?;
            let Some(t_row) = t_rows.first() else {
                return Err(LakeError::NotFound(format!(
                    "DuckLake table '{id}' not found"
                )));
            };
            let table_id = t_row
                .get(0)
                .and_then(SqlParam::as_i64)
                .ok_or_else(|| {
                    LakeError::Catalog("missing table_id in ducklake_table".to_string())
                })?;
            let table_path = t_row
                .get(1)
                .and_then(SqlParam::as_str)
                .unwrap_or_default()
                .to_string();

            let col_sql = dialect.render_sql(
                "SELECT column_id, column_name, column_type, nulls_allowed FROM ducklake_column \
                 WHERE table_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) \
                 ORDER BY column_order ASC",
            );
            let col_rows = tx
                .query(
                    &col_sql,
                    &[
                        SqlParam::Int64(table_id),
                        SqlParam::Int64(latest_snap),
                        SqlParam::Int64(latest_snap),
                    ],
                )
                .await?;
            let mut col_defs = Vec::with_capacity(col_rows.len());
            let mut col_ids = Vec::with_capacity(col_rows.len());
            for row in col_rows {
                let cid = row.get(0).and_then(SqlParam::as_i64).unwrap_or(0);
                let cname = row
                    .get(1)
                    .and_then(SqlParam::as_str)
                    .unwrap_or_default()
                    .to_string();
                validate_sql_identifier(&cname)?;
                let ctype = row
                    .get(2)
                    .and_then(SqlParam::as_str)
                    .unwrap_or("varchar")
                    .to_string();
                let nullable = row.get(3).and_then(SqlParam::as_bool).unwrap_or(true);
                col_ids.push((cid, cname.clone()));
                col_defs.push((cid, cname, ctype, nullable));
            }
            let arrow_schema = ducklake_columns_to_arrow_schema(&col_defs)?;
            Ok((table_id, schema_id, schema_version, table_path, arrow_schema, col_ids))
        }
        .await;

        let (table_id, schema_id, schema_version, table_path, arrow_schema, col_ids) = match loaded
        {
            Ok(v) => {
                tx.commit().await?;
                v
            }
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };

        let table = DuckLakeTable::new(
            id.clone(),
            table_id,
            schema_id,
            schema_version,
            table_path,
            arrow_schema,
            col_ids,
            Arc::clone(&self.backend),
            Arc::clone(&self.store),
            self.config.clone(),
        );
        table.refresh_snapshots().await?;
        Ok(Arc::new(table))
    }

    /// Create a concrete [`DuckLakeTable`] inside an ACID SQL snapshot transaction.
    pub async fn create_ducklake_table(
        &self,
        id: &TableIdentifier,
        schema: SchemaRef,
    ) -> Result<Arc<DuckLakeTable>, LakeError> {
        if schema.fields().is_empty() {
            return Err(LakeError::InvalidSchema(
                "DuckLake table schema must have at least one column".to_string(),
            ));
        }
        validate_sql_identifier(&id.name)?;
        for field in schema.fields() {
            validate_sql_identifier(field.name())?;
        }

        let dialect = self.backend.dialect();
        let schema_name = Self::resolve_schema_name(&id.namespace)?;

        let mut tx = self.backend.begin().await?;
        let created = async {
            let (cur_snap, cur_schema_ver, next_cat_id, next_file_id) =
                read_latest_snapshot_full(&mut *tx, dialect).await?;

            let schema_sql = dialect.render_sql(
                "SELECT schema_id, path FROM ducklake_schema \
                 WHERE schema_name = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)",
            );
            let s_rows = tx
                .query(
                    &schema_sql,
                    &[
                        SqlParam::Text(schema_name.clone()),
                        SqlParam::Int64(cur_snap),
                        SqlParam::Int64(cur_snap),
                    ],
                )
                .await?;
            let Some(s_row) = s_rows.first() else {
                return Err(LakeError::NotFound(format!(
                    "DuckLake namespace '{schema_name}' does not exist"
                )));
            };
            let schema_id = s_row
                .get(0)
                .and_then(SqlParam::as_i64)
                .ok_or_else(|| LakeError::Catalog("missing schema_id".to_string()))?;
            let schema_path = s_row
                .get(1)
                .and_then(SqlParam::as_str)
                .unwrap_or("main/")
                .trim_end_matches('/')
                .to_string();

            let dup_sql = dialect.render_sql(
                "SELECT table_id FROM ducklake_table \
                 WHERE schema_id = ? AND table_name = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)",
            );
            let existing = tx
                .query(
                    &dup_sql,
                    &[
                        SqlParam::Int64(schema_id),
                        SqlParam::Text(id.name.clone()),
                        SqlParam::Int64(cur_snap),
                        SqlParam::Int64(cur_snap),
                    ],
                )
                .await?;
            if !existing.is_empty() {
                return Err(LakeError::Conflict(format!(
                    "DuckLake table '{id}' already exists"
                )));
            }

            let new_snap = cur_snap + 1;
            let new_schema_ver = cur_schema_ver + 1;
            let table_id = next_cat_id;
            let mut col_id_cursor = table_id + 1;
            let table_path = format!("{schema_path}/{}/", id.name);

            let now_param = snapshot_time_param(dialect, chrono::Utc::now());
            let next_cat_after = col_id_cursor + schema.fields().len() as i64;
            let ins_snap = dialect.render_sql(
                "INSERT INTO ducklake_snapshot(snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) \
                 VALUES (?, ?, ?, ?, ?)",
            );
            tx.execute(
                &ins_snap,
                &[
                    SqlParam::Int64(new_snap),
                    now_param,
                    SqlParam::Int64(new_schema_ver),
                    SqlParam::Int64(next_cat_after),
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
                    SqlParam::Int64(new_snap),
                    SqlParam::Text(format!("created_table:\"{schema_name}\".\"{}\"", id.name)),
                ],
            )
            .await?;

            let ins_tbl = dialect.render_sql(
                "INSERT INTO ducklake_table(table_id, table_uuid, begin_snapshot, end_snapshot, schema_id, table_name, path, path_is_relative) \
                 VALUES (?, ?, ?, NULL, ?, ?, ?, ?)",
            );
            tx.execute(
                &ins_tbl,
                &[
                    SqlParam::Int64(table_id),
                    SqlParam::Text(uuid::Uuid::new_v4().to_string()),
                    SqlParam::Int64(new_snap),
                    SqlParam::Int64(schema_id),
                    SqlParam::Text(id.name.clone()),
                    SqlParam::Text(table_path.clone()),
                    SqlParam::Bool(true),
                ],
            )
            .await?;

            let ins_col = dialect.render_sql(
                "INSERT INTO ducklake_column(column_id, begin_snapshot, end_snapshot, table_id, column_order, column_name, column_type, initial_default, default_value, nulls_allowed, parent_column) \
                 VALUES (?, ?, NULL, ?, ?, ?, ?, NULL, NULL, ?, NULL)",
            );
            let mut col_ids = Vec::with_capacity(schema.fields().len());
            let mut col_defs = Vec::with_capacity(schema.fields().len());
            for (order, field) in schema.fields().iter().enumerate() {
                let cid = col_id_cursor;
                col_id_cursor += 1;
                let dl_type = arrow_type_to_ducklake(field.data_type(), field.metadata())?;
                tx.execute(
                    &ins_col,
                    &[
                        SqlParam::Int64(cid),
                        SqlParam::Int64(new_snap),
                        SqlParam::Int64(table_id),
                        SqlParam::Int64((order + 1) as i64),
                        SqlParam::Text(field.name().clone()),
                        SqlParam::Text(dl_type.clone()),
                        SqlParam::Bool(field.is_nullable()),
                    ],
                )
                .await?;
                col_ids.push((cid, field.name().clone()));
                col_defs.push((cid, field.name().clone(), dl_type, field.is_nullable()));
            }
            let arrow_schema = ducklake_columns_to_arrow_schema(&col_defs)?;
            Ok((table_id, schema_id, new_schema_ver, table_path, arrow_schema, col_ids))
        }
        .await;

        let (table_id, schema_id, new_schema_ver, table_path, arrow_schema, col_ids) = match created
        {
            Ok(v) => {
                tx.commit().await?;
                v
            }
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };

        let table = DuckLakeTable::new(
            id.clone(),
            table_id,
            schema_id,
            new_schema_ver,
            table_path,
            arrow_schema,
            col_ids,
            Arc::clone(&self.backend),
            Arc::clone(&self.store),
            self.config.clone(),
        );
        table.refresh_snapshots().await?;
        Ok(Arc::new(table))
    }
}

#[async_trait]
impl LakeCatalog for DuckLakeCatalog {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn list_namespaces(
        &self,
        _parent: Option<&[String]>,
    ) -> Result<Vec<Vec<String>>, LakeError> {
        let dialect = self.backend.dialect();
        let mut tx = self.backend.begin().await?;
        let res = async {
            let (latest_snap, _) = read_latest_snapshot_state(&mut *tx, dialect).await?;
            let sql = dialect.render_sql(
                "SELECT schema_name FROM ducklake_schema \
                 WHERE begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) \
                 ORDER BY schema_name ASC",
            );
            tx.query(
                &sql,
                &[SqlParam::Int64(latest_snap), SqlParam::Int64(latest_snap)],
            )
            .await
        }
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
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                r.get(0)
                    .and_then(SqlParam::as_str)
                    .map(|s| vec![s.to_string()])
            })
            .collect())
    }

    async fn create_namespace(
        &self,
        namespace: &[String],
        _properties: HashMap<String, String>,
    ) -> Result<(), LakeError> {
        let schema_name = Self::resolve_schema_name(namespace)?;
        let dialect = self.backend.dialect();
        let mut tx = self.backend.begin().await?;
        let res: Result<(), LakeError> = async {
            let (cur_snap, cur_schema_ver, next_cat_id, next_file_id) =
                read_latest_snapshot_full(&mut *tx, dialect).await?;

            let check_sql = dialect.render_sql(
                "SELECT schema_id FROM ducklake_schema \
                 WHERE schema_name = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)",
            );
            let existing = tx
                .query(
                    &check_sql,
                    &[
                        SqlParam::Text(schema_name.clone()),
                        SqlParam::Int64(cur_snap),
                        SqlParam::Int64(cur_snap),
                    ],
                )
                .await?;
            if !existing.is_empty() {
                return Err(LakeError::Conflict(format!(
                    "DuckLake namespace '{schema_name}' already exists"
                )));
            }

            let new_snap = cur_snap + 1;
            let new_schema_ver = cur_schema_ver + 1;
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
                    SqlParam::Int64(new_schema_ver),
                    SqlParam::Int64(next_cat_id + 1),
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
                    SqlParam::Int64(new_snap),
                    SqlParam::Text(format!("created_schema:\"{schema_name}\"")),
                ],
            )
            .await?;

            let ins_schema = dialect.render_sql(
                "INSERT INTO ducklake_schema(schema_id, schema_uuid, begin_snapshot, end_snapshot, schema_name, path, path_is_relative) \
                 VALUES (?, ?, ?, NULL, ?, ?, ?)",
            );
            tx.execute(
                &ins_schema,
                &[
                    SqlParam::Int64(next_cat_id),
                    SqlParam::Text(uuid::Uuid::new_v4().to_string()),
                    SqlParam::Int64(new_snap),
                    SqlParam::Text(schema_name.clone()),
                    SqlParam::Text(format!("{schema_name}/")),
                    SqlParam::Bool(true),
                ],
            )
            .await?;
            Ok(())
        }
        .await;
        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<TableIdentifier>, LakeError> {
        let schema_name = Self::resolve_schema_name(namespace)?;
        let dialect = self.backend.dialect();
        let mut tx = self.backend.begin().await?;
        let res = async {
            let (latest_snap, _) = read_latest_snapshot_state(&mut *tx, dialect).await?;
            let sql = dialect.render_sql(
                "SELECT t.table_name FROM ducklake_table t \
                 JOIN ducklake_schema s ON t.schema_id = s.schema_id \
                 WHERE s.schema_name = ? \
                 AND s.begin_snapshot <= ? AND (s.end_snapshot IS NULL OR s.end_snapshot > ?) \
                 AND t.begin_snapshot <= ? AND (t.end_snapshot IS NULL OR t.end_snapshot > ?) \
                 ORDER BY t.table_name ASC",
            );
            tx.query(
                &sql,
                &[
                    SqlParam::Text(schema_name),
                    SqlParam::Int64(latest_snap),
                    SqlParam::Int64(latest_snap),
                    SqlParam::Int64(latest_snap),
                    SqlParam::Int64(latest_snap),
                ],
            )
            .await
        }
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
        let ns_vec = if namespace.is_empty() {
            vec!["main".to_string()]
        } else {
            namespace.to_vec()
        };
        rows.into_iter()
            .filter_map(|r| r.get(0).and_then(SqlParam::as_str).map(str::to_string))
            .map(|name| TableIdentifier::new(ns_vec.clone(), name))
            .collect()
    }

    async fn load_table(&self, id: &TableIdentifier) -> Result<Arc<dyn LakeTable>, LakeError> {
        let table = self.load_ducklake_table(id).await?;
        Ok(table)
    }

    async fn create_table(
        &self,
        id: &TableIdentifier,
        schema: SchemaRef,
        _partition_spec: Option<PartitionSpec>,
        _properties: HashMap<String, String>,
    ) -> Result<Arc<dyn LakeTable>, LakeError> {
        let table = self.create_ducklake_table(id, schema).await?;
        Ok(table)
    }

    async fn drop_table(&self, id: &TableIdentifier) -> Result<(), LakeError> {
        let schema_name = Self::resolve_schema_name(&id.namespace)?;
        validate_sql_identifier(&id.name)?;
        let dialect = self.backend.dialect();
        let mut tx = self.backend.begin().await?;
        let res: Result<(), LakeError> = async {
            let (cur_snap, cur_schema_ver, next_cat_id, next_file_id) =
                read_latest_snapshot_full(&mut *tx, dialect).await?;

            let find_sql = dialect.render_sql(
                "SELECT t.table_id FROM ducklake_table t \
                 JOIN ducklake_schema s ON t.schema_id = s.schema_id \
                 WHERE s.schema_name = ? AND t.table_name = ? \
                 AND s.begin_snapshot <= ? AND (s.end_snapshot IS NULL OR s.end_snapshot > ?) \
                 AND t.begin_snapshot <= ? AND (t.end_snapshot IS NULL OR t.end_snapshot > ?)",
            );
            let rows = tx
                .query(
                    &find_sql,
                    &[
                        SqlParam::Text(schema_name.clone()),
                        SqlParam::Text(id.name.clone()),
                        SqlParam::Int64(cur_snap),
                        SqlParam::Int64(cur_snap),
                        SqlParam::Int64(cur_snap),
                        SqlParam::Int64(cur_snap),
                    ],
                )
                .await?;
            let Some(table_id) = rows
                .first()
                .and_then(|r| r.get(0))
                .and_then(SqlParam::as_i64)
            else {
                return Err(LakeError::NotFound(format!(
                    "DuckLake table '{id}' not found"
                )));
            };

            let new_snap = cur_snap + 1;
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
                    SqlParam::Int64(cur_schema_ver + 1),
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
                    SqlParam::Int64(new_snap),
                    SqlParam::Text(format!("dropped_table:\"{schema_name}\".\"{}\"", id.name)),
                ],
            )
            .await?;

            let upd = dialect.render_sql(
                "UPDATE ducklake_table SET end_snapshot = ? WHERE table_id = ? AND end_snapshot IS NULL",
            );
            tx.execute(
                &upd,
                &[SqlParam::Int64(new_snap), SqlParam::Int64(table_id)],
            )
            .await?;
            Ok(())
        }
        .await;
        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }
}

pub(crate) async fn read_latest_snapshot_state(
    tx: &mut dyn crate::ducklake::sql_backend::DuckLakeSqlTransaction,
    dialect: DuckLakeSqlDialect,
) -> Result<(i64, i64), LakeError> {
    let limit_clause = if dialect == DuckLakeSqlDialect::Oracle {
        "FETCH FIRST 1 ROWS ONLY"
    } else {
        "LIMIT 1"
    };
    let sql = format!(
        "SELECT snapshot_id, schema_version FROM ducklake_snapshot ORDER BY snapshot_id DESC {limit_clause}"
    );
    let rows = tx.query(&sql, &[]).await?;
    let row = rows
        .first()
        .ok_or_else(|| LakeError::Catalog("ducklake_snapshot table is empty".to_string()))?;
    let snap_id = row.get(0).and_then(SqlParam::as_i64).unwrap_or(0);
    let schema_ver = row.get(1).and_then(SqlParam::as_i64).unwrap_or(0);
    Ok((snap_id, schema_ver))
}

pub(crate) async fn read_latest_snapshot_full(
    tx: &mut dyn crate::ducklake::sql_backend::DuckLakeSqlTransaction,
    dialect: DuckLakeSqlDialect,
) -> Result<(i64, i64, i64, i64), LakeError> {
    let limit_clause = if dialect == DuckLakeSqlDialect::Oracle {
        "FETCH FIRST 1 ROWS ONLY"
    } else {
        "LIMIT 1"
    };
    let sql = format!(
        "SELECT snapshot_id, schema_version, next_catalog_id, next_file_id \
         FROM ducklake_snapshot ORDER BY snapshot_id DESC {limit_clause}"
    );
    let rows = tx.query(&sql, &[]).await?;
    let row = rows
        .first()
        .ok_or_else(|| LakeError::Catalog("ducklake_snapshot table is empty".to_string()))?;
    let snap_id = row.get(0).and_then(SqlParam::as_i64).unwrap_or(0);
    let schema_ver = row.get(1).and_then(SqlParam::as_i64).unwrap_or(0);
    let next_cat = row.get(2).and_then(SqlParam::as_i64).unwrap_or(1);
    let next_file = row.get(3).and_then(SqlParam::as_i64).unwrap_or(1);
    Ok((snap_id, schema_ver, next_cat, next_file))
}
