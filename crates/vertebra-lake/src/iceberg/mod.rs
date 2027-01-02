//! Apache Iceberg v1/v2 REST and object-store catalog backend.

pub mod manifest;
pub mod metadata;
pub mod pruning;
pub mod rest;
pub mod storage_catalog;
pub mod table;

pub use manifest::{
    DataFileContent, FieldSummary, IcebergDataFile, ManifestEntry, ManifestListEntry,
    ManifestStatus, decode_iceberg_single_value, encode_iceberg_single_value, read_manifest,
    read_manifest_list, write_manifest, write_manifest_list,
};
pub use metadata::{
    IcebergNestedField, IcebergPartitionField, IcebergPartitionSpec, IcebergSchema,
    IcebergSnapshot, IcebergTableMetadata, IcebergType, MetadataLogEntry, SnapshotLogEntry,
    SnapshotRef, arrow_schema_to_iceberg, iceberg_schema_to_arrow, iceberg_type_to_arrow,
    join_location_uri, normalize_object_key,
};
pub use pruning::{
    apply_position_deletes, data_file_to_column_stats, prune_manifest_entries, prune_manifest_list,
};
pub use rest::{IcebergRestAuth, IcebergRestCatalog, IcebergRestCatalogConfig};
pub use storage_catalog::{IcebergStorageCatalog, IcebergStorageCatalogConfig};
pub use table::{IcebergCommitter, IcebergTable, written_file_to_iceberg_data_file};
