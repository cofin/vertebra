//! Format-neutral lakehouse catalog, table, snapshot, and partition metadata traits.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::LakeError;
use crate::parquet_io::ColumnStats;
use crate::scan::{ScalarValue, ScanPlan, ScanRequest, TableScanBuilder};

/// Namespace-qualified table identifier (for example, `["analytics", "events"]` + `"clicks"`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TableIdentifier {
    pub namespace: Vec<String>,
    pub name: String,
}

impl TableIdentifier {
    /// Construct a new [`TableIdentifier`], rejecting empty table names or empty segments.
    pub fn new(namespace: Vec<String>, name: impl Into<String>) -> Result<Self, LakeError> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(LakeError::InvalidInput(
                "table name must not be empty".to_string(),
            ));
        }
        if namespace.iter().any(|s| s.trim().is_empty()) {
            return Err(LakeError::InvalidInput(
                "namespace segments must not be empty".to_string(),
            ));
        }
        Ok(Self { namespace, name })
    }

    /// Parse a dot-separated identifier (`"db.schema.table"` -> `namespace: ["db", "schema"]`, `name: "table"`).
    pub fn parse(raw: &str) -> Result<Self, LakeError> {
        let parts: Vec<String> = raw
            .split('.')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        let Some((name, ns)) = parts.split_last() else {
            return Err(LakeError::InvalidInput(
                "table identifier must not be empty".to_string(),
            ));
        };
        Self::new(ns.to_vec(), name.clone())
    }
}

impl fmt::Display for TableIdentifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.namespace.is_empty() {
            f.write_str(&self.name)
        } else {
            write!(f, "{}.{}", self.namespace.join("."), self.name)
        }
    }
}

/// Immutable point-in-time snapshot summary for an Iceberg or DuckLake table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSnapshot {
    pub snapshot_id: i64,
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list: Option<String>,
    pub summary: HashMap<String, String>,
}

/// Iceberg-compatible partition transform applied to a source schema column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionTransform {
    Identity,
    Bucket(u32),
    Truncate(u32),
    Year,
    Month,
    Day,
    Hour,
    Void,
}

impl PartitionTransform {
    /// Format this transform using Apache Iceberg spec strings (`identity`, `bucket[N]`, etc.).
    #[must_use]
    pub fn as_iceberg_str(&self) -> String {
        match self {
            Self::Identity => "identity".to_string(),
            Self::Bucket(n) => format!("bucket[{n}]"),
            Self::Truncate(w) => format!("truncate[{w}]"),
            Self::Year => "year".to_string(),
            Self::Month => "month".to_string(),
            Self::Day => "day".to_string(),
            Self::Hour => "hour".to_string(),
            Self::Void => "void".to_string(),
        }
    }

    /// Parse an Apache Iceberg transform string.
    pub fn parse_iceberg_str(raw: &str) -> Result<Self, LakeError> {
        let lower = raw.trim().to_ascii_lowercase();
        match lower.as_str() {
            "identity" => Ok(Self::Identity),
            "year" => Ok(Self::Year),
            "month" => Ok(Self::Month),
            "day" => Ok(Self::Day),
            "hour" => Ok(Self::Hour),
            "void" => Ok(Self::Void),
            _ => {
                if let Some(rest) = lower
                    .strip_prefix("bucket[")
                    .and_then(|s| s.strip_suffix(']'))
                {
                    let n = rest.parse::<u32>().map_err(|_| {
                        LakeError::InvalidInput(format!("invalid bucket transform '{raw}'"))
                    })?;
                    if n == 0 {
                        return Err(LakeError::InvalidInput(format!(
                            "bucket transform requires positive count >= 1: '{raw}'"
                        )));
                    }
                    return Ok(Self::Bucket(n));
                }
                if let Some(rest) = lower
                    .strip_prefix("truncate[")
                    .and_then(|s| s.strip_suffix(']'))
                {
                    let w = rest.parse::<u32>().map_err(|_| {
                        LakeError::InvalidInput(format!("invalid truncate transform '{raw}'"))
                    })?;
                    if w == 0 {
                        return Err(LakeError::InvalidInput(format!(
                            "truncate transform requires positive width >= 1: '{raw}'"
                        )));
                    }
                    return Ok(Self::Truncate(w));
                }
                Err(LakeError::Unsupported(format!(
                    "unsupported partition transform '{raw}'"
                )))
            }
        }
    }
}

/// Single partition field binding a source column field ID to a transform.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionField {
    pub source_id: i32,
    pub field_id: i32,
    pub name: String,
    pub transform: PartitionTransform,
}

/// Partition specification attached to a table.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSpec {
    pub spec_id: i32,
    pub fields: Vec<PartitionField>,
}

/// Planned Parquet data file with partition values, column statistics, and paired delete files.
#[derive(Clone, Debug, PartialEq)]
pub struct DataFileEntry {
    pub path: String,
    pub file_size_bytes: u64,
    pub record_count: u64,
    pub partition_values: HashMap<String, Option<ScalarValue>>,
    pub column_stats: Vec<ColumnStats>,
    pub delete_files: Vec<String>,
}

/// Format-neutral catalog interface implemented by Iceberg and DuckLake backends.
#[async_trait]
pub trait LakeCatalog: Send + Sync {
    /// Downcast hook for backend-specific operations such as metadata-only projection validation.
    fn as_any(&self) -> &dyn std::any::Any;

    /// List child namespaces under `parent` (or top-level namespaces when `None`).
    async fn list_namespaces(
        &self,
        parent: Option<&[String]>,
    ) -> Result<Vec<Vec<String>>, LakeError>;

    /// Create a namespace with optional catalog properties.
    async fn create_namespace(
        &self,
        namespace: &[String],
        properties: HashMap<String, String>,
    ) -> Result<(), LakeError>;

    /// List all tables inside `namespace`.
    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<TableIdentifier>, LakeError>;

    /// Load an existing table by identifier.
    async fn load_table(&self, id: &TableIdentifier) -> Result<Arc<dyn LakeTable>, LakeError>;

    /// Create a new table with `schema`, optional `partition_spec`, and `properties`.
    async fn create_table(
        &self,
        id: &TableIdentifier,
        schema: SchemaRef,
        partition_spec: Option<PartitionSpec>,
        properties: HashMap<String, String>,
    ) -> Result<Arc<dyn LakeTable>, LakeError>;

    /// Drop a table from the catalog.
    async fn drop_table(&self, id: &TableIdentifier) -> Result<(), LakeError>;
}

/// Format-neutral table interface supporting time travel, pruned scans, and atomic appends.
#[async_trait]
pub trait LakeTable: Send + Sync {
    /// Downcast hook for backend-specific operations such as metadata-only projection.
    fn as_any(&self) -> &dyn std::any::Any;

    /// Return this table's catalog identifier.
    fn identifier(&self) -> &TableIdentifier;

    /// Return the current Arrow schema of this table.
    fn schema(&self) -> SchemaRef;

    /// Return the active snapshot, or `None` if the table has zero snapshots.
    fn current_snapshot(&self) -> Option<TableSnapshot>;

    /// Return all known snapshots ordered chronologically.
    fn snapshots(&self) -> Vec<TableSnapshot>;

    /// Resolve a specific snapshot by ID.
    fn snapshot_by_id(&self, snapshot_id: i64) -> Result<TableSnapshot, LakeError> {
        self.snapshots()
            .into_iter()
            .find(|s| s.snapshot_id == snapshot_id)
            .ok_or_else(|| LakeError::NotFound(format!("snapshot {snapshot_id} not found")))
    }

    /// Resolve the latest snapshot whose `timestamp_ms <= timestamp_ms`.
    fn snapshot_at_timestamp_ms(&self, timestamp_ms: i64) -> Result<TableSnapshot, LakeError> {
        self.snapshots()
            .into_iter()
            .filter(|s| s.timestamp_ms <= timestamp_ms)
            .max_by_key(|s| (s.timestamp_ms, s.snapshot_id))
            .ok_or_else(|| {
                LakeError::NotFound(format!(
                    "no snapshot found at or before timestamp {timestamp_ms} ms"
                ))
            })
    }

    /// Plan a scan for `request`, returning pruned Parquet data files, delete files, and optional inlined batches.
    async fn plan_scan(&self, request: &ScanRequest) -> Result<ScanPlan, LakeError>;

    /// Start a fluent [`TableScanBuilder`] bound to `self`.
    fn scan(self: Arc<Self>) -> TableScanBuilder
    where
        Self: Sized + 'static,
    {
        TableScanBuilder::new(self)
    }

    /// Atomically append Arrow `RecordBatch`es to this table and return the committed snapshot.
    async fn append_batches(&self, batches: Vec<RecordBatch>) -> Result<TableSnapshot, LakeError>;

    /// Atomically append Arrow `RecordBatch`es using explicit [`crate::parquet_io::ParquetWriteOptions`].
    async fn append_batches_with_options(
        &self,
        batches: Vec<RecordBatch>,
        _options: crate::parquet_io::ParquetWriteOptions,
    ) -> Result<TableSnapshot, LakeError> {
        self.append_batches(batches).await
    }
}

fn canonical_scheme(scheme: &str) -> &str {
    match scheme.to_ascii_lowercase().as_str() {
        "local" => "file",
        "s3a" | "s3n" => "s3",
        "gcs" => "gs",
        "abfss" => "abfs",
        _ => scheme,
    }
}

pub(crate) fn is_traversal_segment(seg: &str) -> bool {
    if seg == "." || seg == ".." {
        return true;
    }
    let lower = seg.to_ascii_lowercase();
    matches!(lower.as_str(), "%2e" | "%2e%2e" | ".%2e" | "%2e.")
}

pub(crate) fn validate_raw_path_no_traversal(raw: &str) -> Result<(), LakeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LakeError::InvalidInput(
            "object path must not be empty".to_string(),
        ));
    }
    if trimmed.contains('\0')
        || trimmed.contains('\\')
        || trimmed.contains('?')
        || trimmed.contains('#')
    {
        return Err(LakeError::InvalidInput(format!(
            "object path '{raw}' contains forbidden control, separator, query, or fragment characters"
        )));
    }
    let path_portion = if let Some((_, after_scheme)) = trimmed.split_once("://") {
        if let Some(slash_idx) = after_scheme.find('/') {
            &after_scheme[slash_idx..]
        } else {
            ""
        }
    } else {
        trimmed
    };
    if path_portion.split('/').any(is_traversal_segment) {
        return Err(LakeError::InvalidInput(format!(
            "object path '{raw}' contains forbidden traversal segments"
        )));
    }
    Ok(())
}

fn path_within_boundary(path: &str, root_path: &str) -> bool {
    let norm_root = root_path.trim_end_matches('/');
    if norm_root.is_empty() {
        return path.starts_with('/') || !path.is_empty();
    }
    path == norm_root
        || (path.len() > norm_root.len()
            && path.starts_with(norm_root)
            && path.as_bytes()[norm_root.len()] == b'/')
}

/// Normalize a lakehouse data/manifest URI (`s3://bucket/key`, `file:///root/key`, `memory://...`,
/// or relative path) into an `ObjectStoreEngine`-relative object key without allowing path escape.
pub fn normalize_object_key(
    warehouse_or_table_root: &str,
    raw_path: &str,
) -> Result<String, LakeError> {
    validate_raw_path_no_traversal(raw_path)?;
    let trimmed = raw_path.trim();
    let root_trimmed = warehouse_or_table_root.trim();

    let relative = if trimmed.contains("://") {
        let parsed = url::Url::parse(trimmed)
            .map_err(|e| LakeError::InvalidInput(format!("invalid object URI '{trimmed}': {e}")))?;
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(LakeError::InvalidInput(format!(
                "object URI '{trimmed}' must not contain query or fragment components"
            )));
        }
        let parsed_scheme = canonical_scheme(parsed.scheme());
        if let Ok(root_url) = url::Url::parse(root_trimmed) {
            let root_scheme = canonical_scheme(root_url.scheme());
            if parsed_scheme != root_scheme {
                return Err(LakeError::InvalidInput(format!(
                    "object URI '{trimmed}' scheme '{}' does not match configured root '{}'",
                    parsed.scheme(),
                    warehouse_or_table_root
                )));
            }
            if parsed_scheme != "memory"
                && (parsed.host_str() != root_url.host_str()
                    || parsed.port() != root_url.port()
                    || parsed.username() != root_url.username())
            {
                return Err(LakeError::InvalidInput(format!(
                    "object URI '{trimmed}' targets a different host/container than '{warehouse_or_table_root}'"
                )));
            }
            let root_path = root_url.path().trim_end_matches('/');
            let obj_path = parsed.path();
            if !root_path.is_empty() && !path_within_boundary(obj_path, root_path) {
                return Err(LakeError::InvalidInput(format!(
                    "object URI '{trimmed}' escapes configured root '{warehouse_or_table_root}'"
                )));
            }
            if parsed_scheme == "file" {
                let stripped = if root_path.is_empty() {
                    obj_path
                } else {
                    obj_path.strip_prefix(root_path).unwrap_or("")
                };
                stripped.trim_start_matches('/').to_string()
            } else {
                obj_path.trim_start_matches('/').to_string()
            }
        } else {
            return Err(LakeError::InvalidInput(format!(
                "object URI '{trimmed}' cannot be confined against non-URL root '{warehouse_or_table_root}'"
            )));
        }
    } else if trimmed.starts_with('/') {
        let root_path = if let Ok(root_url) = url::Url::parse(root_trimmed) {
            root_url.path().trim_end_matches('/').to_string()
        } else {
            root_trimmed.trim_end_matches('/').to_string()
        };
        if !root_path.is_empty() && root_path.starts_with('/') {
            if !path_within_boundary(trimmed, &root_path) {
                return Err(LakeError::InvalidInput(format!(
                    "absolute path '{trimmed}' escapes configured root '{warehouse_or_table_root}'"
                )));
            }
            trimmed[root_path.len()..]
                .trim_start_matches('/')
                .to_string()
        } else {
            return Err(LakeError::InvalidInput(format!(
                "absolute path '{trimmed}' is not allowed for root '{warehouse_or_table_root}'"
            )));
        }
    } else if !root_trimmed.is_empty()
        && !root_trimmed.contains("://")
        && path_within_boundary(trimmed, root_trimmed)
    {
        trimmed[root_trimmed.trim_end_matches('/').len()..]
            .trim_start_matches('/')
            .to_string()
    } else {
        trimmed.trim_start_matches('/').to_string()
    };

    if relative.is_empty()
        || relative.contains('\0')
        || relative.contains('\\')
        || relative.split('/').any(is_traversal_segment)
    {
        return Err(LakeError::InvalidInput(format!(
            "object path '{raw_path}' contains forbidden traversal segments"
        )));
    }
    Ok(relative)
}

/// Join a root URI (`s3://bucket/prefix`, `file:///tmp/wh`, `memory://wh`) with a relative key.
#[must_use]
pub fn join_location_uri(root_uri: &str, relative_key: &str) -> String {
    let base = root_uri.trim_end_matches('/');
    let rel = relative_key.trim_start_matches('/');
    if base.is_empty() {
        rel.to_string()
    } else {
        format!("{base}/{rel}")
    }
}
