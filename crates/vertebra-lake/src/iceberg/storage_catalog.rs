//! Object-store / Hadoop-layout Apache Iceberg catalog using conditional `PutMode::Create`.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Mutex;
use vertebra_storage::store::{ObjectStoreEngine, PutConditionalOptions, StorageError};

use crate::catalog::{LakeCatalog, LakeTable, PartitionSpec, TableIdentifier};
use crate::error::LakeError;
use crate::iceberg::metadata::{
    IcebergSnapshot, IcebergTableMetadata, MetadataLogEntry, join_location_uri,
};
use crate::iceberg::table::{IcebergCommitter, IcebergTable};

/// Configuration for an object-store-backed Iceberg catalog (`metadata/version-hint.text` +
/// `v<N>.metadata.json`).
#[derive(Clone)]
pub struct IcebergStorageCatalogConfig {
    pub warehouse_uri: String,
    pub storage_options: HashMap<String, String>,
}

impl fmt::Debug for IcebergStorageCatalogConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergStorageCatalogConfig")
            .field("warehouse_uri", &self.warehouse_uri)
            .field("storage_options", &"<redacted>")
            .finish()
    }
}

/// Object-store / Hadoop Apache Iceberg catalog operating directly over `ObjectStoreEngine`.
pub struct IcebergStorageCatalog {
    warehouse_uri: String,
    warehouse_prefix: String,
    store: Arc<ObjectStoreEngine>,
}

impl IcebergStorageCatalog {
    /// Open an Iceberg storage catalog from `config` using `ObjectStoreEngine::from_url`.
    pub fn open(config: IcebergStorageCatalogConfig) -> Result<Self, LakeError> {
        let store = ObjectStoreEngine::from_url(
            &config.warehouse_uri,
            if config.storage_options.is_empty() {
                None
            } else {
                Some(&config.storage_options)
            },
        )?;
        Ok(Self::from_store(config.warehouse_uri, Arc::new(store)))
    }

    /// Construct an Iceberg storage catalog over an existing `Arc<ObjectStoreEngine>`.
    #[must_use]
    pub fn from_store(warehouse_uri: impl Into<String>, store: Arc<ObjectStoreEngine>) -> Self {
        let warehouse_uri = warehouse_uri.into();
        let warehouse_prefix = extract_warehouse_prefix(&warehouse_uri);
        Self {
            warehouse_uri,
            warehouse_prefix,
            store,
        }
    }

    /// Return the underlying [`ObjectStoreEngine`].
    #[must_use]
    pub fn store(&self) -> &Arc<ObjectStoreEngine> {
        &self.store
    }

    /// Return the configured warehouse URI.
    #[must_use]
    pub fn warehouse_uri(&self) -> &str {
        &self.warehouse_uri
    }

    fn namespace_prefix(&self, namespace: &[String]) -> Result<String, LakeError> {
        for seg in namespace {
            validate_segment(seg)?;
        }
        let joined = namespace.join("/");
        if self.warehouse_prefix.is_empty() {
            Ok(joined)
        } else if joined.is_empty() {
            Ok(self.warehouse_prefix.clone())
        } else {
            Ok(format!("{}/{joined}", self.warehouse_prefix))
        }
    }

    fn table_prefix(&self, id: &TableIdentifier) -> Result<String, LakeError> {
        validate_segment(&id.name)?;
        let ns_prefix = self.namespace_prefix(&id.namespace)?;
        if ns_prefix.is_empty() {
            Ok(id.name.clone())
        } else {
            Ok(format!("{ns_prefix}/{}", id.name))
        }
    }

    async fn resolve_latest_version(&self, table_prefix: &str) -> Result<Option<u64>, LakeError> {
        const MAX_FORWARD_PROBES: u64 = 64;
        let hint_path = format!("{table_prefix}/metadata/version-hint.text");
        if let Ok(raw) = self.store.get(&hint_path).await
            && let Ok(text) = std::str::from_utf8(&raw)
            && let Ok(hint_ver) = text.trim().parse::<u64>()
        {
            let hint_meta = format!("{table_prefix}/metadata/v{hint_ver}.metadata.json");
            if self.store.head(&hint_meta).await.is_ok() {
                let mut current = hint_ver;
                let mut exhausted_probes = true;
                for _ in 0..MAX_FORWARD_PROBES {
                    let Some(next) = current.checked_add(1) else {
                        exhausted_probes = false;
                        break;
                    };
                    let probe_key = format!("{table_prefix}/metadata/v{next}.metadata.json");
                    if self.store.head(&probe_key).await.is_ok() {
                        current = next;
                    } else {
                        exhausted_probes = false;
                        break;
                    }
                }
                if !exhausted_probes {
                    return Ok(Some(current));
                }
            }
        }

        let meta_prefix = format!("{table_prefix}/metadata/");
        let objects = self.store.list(Some(&meta_prefix)).await?;
        let mut highest: Option<u64> = None;
        for obj in objects {
            if let Some(fname) = obj.path.rsplit('/').next()
                && let Some(num_str) = fname
                    .strip_prefix('v')
                    .and_then(|s| s.strip_suffix(".metadata.json"))
                && let Ok(v) = num_str.parse::<u64>()
            {
                highest = Some(highest.map_or(v, |cur| cur.max(v)));
            }
        }
        Ok(highest)
    }

    /// Load a concrete [`IcebergTable`] directly (useful for metadata-only projection).
    pub async fn load_iceberg_table(
        &self,
        id: &TableIdentifier,
    ) -> Result<Arc<IcebergTable>, LakeError> {
        let table_prefix = self.table_prefix(id)?;
        let Some(version) = self.resolve_latest_version(&table_prefix).await? else {
            return Err(LakeError::NotFound(format!(
                "Iceberg table '{id}' not found"
            )));
        };
        let meta_key = format!("{table_prefix}/metadata/v{version}.metadata.json");
        let bytes = self.store.get(&meta_key).await.map_err(|e| {
            if e.to_string().to_ascii_lowercase().contains("not found") {
                LakeError::NotFound(format!("Iceberg table '{id}' metadata missing"))
            } else {
                LakeError::Storage(e)
            }
        })?;
        let metadata: IcebergTableMetadata = serde_json::from_slice(&bytes)?;
        metadata.validate()?;
        let committer = Arc::new(StorageTableCommitter {
            store: Arc::clone(&self.store),
            warehouse_base_uri: warehouse_key_base_uri(&self.warehouse_uri, &self.warehouse_prefix),
            table_prefix,
            state: Mutex::new(StorageCommitState {
                version,
                snapshot_id: metadata.current_snapshot_id,
            }),
        });
        Ok(Arc::new(IcebergTable::new_with_store_root(
            id.clone(),
            metadata,
            Arc::clone(&self.store),
            self.warehouse_uri.clone(),
            committer,
        )?))
    }

    /// Create a concrete [`IcebergTable`] directly (useful for metadata-only projection).
    pub async fn create_iceberg_table(
        &self,
        id: &TableIdentifier,
        schema: SchemaRef,
        partition_spec: Option<PartitionSpec>,
        properties: HashMap<String, String>,
    ) -> Result<Arc<IcebergTable>, LakeError> {
        let table_prefix = self.table_prefix(id)?;
        let base_uri = warehouse_key_base_uri(&self.warehouse_uri, &self.warehouse_prefix);
        let location = join_location_uri(&base_uri, &table_prefix);
        let metadata = IcebergTableMetadata::new_v2(location, &schema, partition_spec, properties)?;
        let payload = serde_json::to_vec_pretty(&metadata)?;
        let v1_key = format!("{table_prefix}/metadata/v1.metadata.json");
        self.store
            .put_opts(
                &v1_key,
                Bytes::from(payload),
                PutConditionalOptions {
                    if_not_exists: true,
                    ..Default::default()
                },
            )
            .await
            .map_err(map_conditional_put_error)?;
        let hint_key = format!("{table_prefix}/metadata/version-hint.text");
        self.store.put(&hint_key, Bytes::from_static(b"1")).await?;

        let committer = Arc::new(StorageTableCommitter {
            store: Arc::clone(&self.store),
            warehouse_base_uri: base_uri,
            table_prefix,
            state: Mutex::new(StorageCommitState {
                version: 1,
                snapshot_id: None,
            }),
        });
        Ok(Arc::new(IcebergTable::new_with_store_root(
            id.clone(),
            metadata,
            Arc::clone(&self.store),
            self.warehouse_uri.clone(),
            committer,
        )?))
    }
}

struct StorageCommitState {
    version: u64,
    snapshot_id: Option<i64>,
}

struct StorageTableCommitter {
    store: Arc<ObjectStoreEngine>,
    warehouse_base_uri: String,
    table_prefix: String,
    state: Mutex<StorageCommitState>,
}

#[async_trait]
impl IcebergCommitter for StorageTableCommitter {
    async fn commit_snapshot(
        &self,
        expected_parent_snapshot_id: Option<i64>,
        new_snapshot: IcebergSnapshot,
        mut updated_metadata: IcebergTableMetadata,
    ) -> Result<IcebergTableMetadata, LakeError> {
        let mut state = self.state.lock().await;
        if state.snapshot_id != expected_parent_snapshot_id {
            return Err(LakeError::Conflict(format!(
                "Iceberg table commit conflict: expected parent snapshot {:?}, current committed snapshot is {:?}",
                expected_parent_snapshot_id, state.snapshot_id
            )));
        }
        let base_ver = state.version;
        let next_ver = base_ver
            .checked_add(1)
            .ok_or_else(|| LakeError::Catalog("Iceberg metadata version overflow".to_string()))?;
        let prev_key = format!("{}/metadata/v{base_ver}.metadata.json", self.table_prefix);
        let next_key = format!("{}/metadata/v{next_ver}.metadata.json", self.table_prefix);

        updated_metadata.metadata_log.push(MetadataLogEntry {
            timestamp_ms: updated_metadata.last_updated_ms,
            metadata_file: join_location_uri(&self.warehouse_base_uri, &prev_key),
        });
        let payload = serde_json::to_vec_pretty(&updated_metadata)?;

        self.store
            .put_opts(
                &next_key,
                Bytes::from(payload),
                PutConditionalOptions {
                    if_not_exists: true,
                    ..Default::default()
                },
            )
            .await
            .map_err(map_conditional_put_error)?;

        let hint_key = format!("{}/metadata/version-hint.text", self.table_prefix);
        let _ = self
            .store
            .put(&hint_key, Bytes::from(next_ver.to_string()))
            .await;
        state.version = next_ver;
        state.snapshot_id = Some(new_snapshot.snapshot_id);
        Ok(updated_metadata)
    }
}

#[async_trait]
impl LakeCatalog for IcebergStorageCatalog {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn list_namespaces(
        &self,
        parent: Option<&[String]>,
    ) -> Result<Vec<Vec<String>>, LakeError> {
        let base_prefix = match parent {
            Some(p) if !p.is_empty() => format!("{}/", self.namespace_prefix(p)?),
            _ => {
                if self.warehouse_prefix.is_empty() {
                    String::new()
                } else {
                    format!("{}/", self.warehouse_prefix)
                }
            }
        };
        let objects = self
            .store
            .list((!base_prefix.is_empty()).then_some(base_prefix.as_str()))
            .await?;
        let mut seen: BTreeSet<Vec<String>> = BTreeSet::new();
        for obj in objects {
            let rel = if self.warehouse_prefix.is_empty() {
                obj.path.as_str()
            } else {
                obj.path
                    .strip_prefix(&format!("{}/", self.warehouse_prefix))
                    .unwrap_or(obj.path.as_str())
            };
            if let Some(ns_path) = rel.strip_suffix("/.namespace.json") {
                let parts: Vec<String> = ns_path.split('/').map(str::to_string).collect();
                if let Some(p) = parent {
                    if parts.len() > p.len() && parts.starts_with(p) {
                        seen.insert(parts);
                    }
                } else if !parts.is_empty() {
                    seen.insert(parts);
                }
            } else if let Some((table_dir, _)) = rel.split_once("/metadata/") {
                let parts: Vec<String> = table_dir.split('/').map(str::to_string).collect();
                if parts.len() >= 2 {
                    let ns = parts[..parts.len() - 1].to_vec();
                    if let Some(p) = parent {
                        if ns.len() > p.len() && ns.starts_with(p) {
                            seen.insert(ns);
                        }
                    } else {
                        seen.insert(ns);
                    }
                }
            }
        }
        Ok(seen.into_iter().collect())
    }

    async fn create_namespace(
        &self,
        namespace: &[String],
        properties: HashMap<String, String>,
    ) -> Result<(), LakeError> {
        if namespace.is_empty() {
            return Err(LakeError::InvalidInput(
                "namespace must not be empty".to_string(),
            ));
        }
        let prefix = self.namespace_prefix(namespace)?;
        let marker = format!("{prefix}/.namespace.json");
        let payload = serde_json::to_vec(&properties)?;
        self.store
            .put_opts(
                &marker,
                Bytes::from(payload),
                PutConditionalOptions {
                    if_not_exists: true,
                    ..Default::default()
                },
            )
            .await
            .map_err(map_conditional_put_error)?;
        Ok(())
    }

    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<TableIdentifier>, LakeError> {
        let prefix = self.namespace_prefix(namespace)?;
        let list_prefix = if prefix.is_empty() {
            None
        } else {
            Some(format!("{prefix}/"))
        };
        let objects = self.store.list(list_prefix.as_deref()).await?;
        let mut names: BTreeSet<String> = BTreeSet::new();
        for obj in objects {
            let rel = match list_prefix.as_deref() {
                Some(lp) => obj.path.strip_prefix(lp).unwrap_or(obj.path.as_str()),
                None => obj.path.as_str(),
            };
            if let Some((table_name, _)) = rel.split_once("/metadata/")
                && !table_name.contains('/')
            {
                names.insert(table_name.to_string());
            }
        }
        names
            .into_iter()
            .map(|name| TableIdentifier::new(namespace.to_vec(), name))
            .collect()
    }

    async fn load_table(&self, id: &TableIdentifier) -> Result<Arc<dyn LakeTable>, LakeError> {
        let table = self.load_iceberg_table(id).await?;
        Ok(table)
    }

    async fn create_table(
        &self,
        id: &TableIdentifier,
        schema: SchemaRef,
        partition_spec: Option<PartitionSpec>,
        properties: HashMap<String, String>,
    ) -> Result<Arc<dyn LakeTable>, LakeError> {
        let table = self
            .create_iceberg_table(id, schema, partition_spec, properties)
            .await?;
        Ok(table)
    }

    async fn drop_table(&self, id: &TableIdentifier) -> Result<(), LakeError> {
        let table_prefix = self.table_prefix(id)?;
        let deleted = self.store.delete_prefix(&table_prefix, 1000).await?;
        if deleted == 0 {
            return Err(LakeError::NotFound(format!(
                "Iceberg table '{id}' not found"
            )));
        }
        Ok(())
    }
}

fn map_conditional_put_error(err: StorageError) -> LakeError {
    if err.is_already_exists() || err.is_precondition() {
        LakeError::Conflict(err.to_string())
    } else {
        LakeError::Storage(err)
    }
}

fn validate_segment(seg: &str) -> Result<(), LakeError> {
    let trimmed = seg.trim();
    if trimmed.is_empty()
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains('\0')
        || trimmed == "."
        || trimmed == ".."
    {
        return Err(LakeError::InvalidInput(format!(
            "invalid catalog identifier segment '{seg}'"
        )));
    }
    Ok(())
}

fn extract_warehouse_prefix(warehouse_uri: &str) -> String {
    if !warehouse_uri.contains("://") {
        return warehouse_uri.trim_matches('/').to_string();
    }
    if let Ok(parsed) = url::Url::parse(warehouse_uri) {
        if parsed.scheme() == "file" || parsed.scheme() == "local" {
            return String::new();
        }
        return parsed.path().trim_matches('/').to_string();
    }
    String::new()
}

fn warehouse_key_base_uri(warehouse_uri: &str, warehouse_prefix: &str) -> String {
    let trimmed = warehouse_uri.trim_end_matches('/');
    if warehouse_prefix.is_empty() {
        return trimmed.to_string();
    }
    if let Some(base) = trimmed.strip_suffix(&format!("/{warehouse_prefix}")) {
        return base.to_string();
    }
    trimmed.to_string()
}
