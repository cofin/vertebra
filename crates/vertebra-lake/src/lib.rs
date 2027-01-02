//! Pure-Rust lakehouse engine for Apache Iceberg and DuckLake over `vertebra-storage` and Arrow.

pub mod catalog;
#[cfg(feature = "ducklake")]
pub mod ducklake;
pub mod error;
#[cfg(feature = "iceberg")]
pub mod iceberg;
pub mod parquet_io;
pub mod partition;
#[cfg(feature = "pyo3")]
pub mod py;
pub mod scan;

pub use catalog::{
    DataFileEntry, LakeCatalog, LakeTable, PartitionField, PartitionSpec, PartitionTransform,
    TableIdentifier, TableSnapshot,
};
pub use error::LakeError;
pub use parquet_io::{
    ColumnStats, ParquetScanStream, ParquetWriteOptions, StorageAsyncFileReader, WrittenDataFile,
    filter_batch_by_position_deletes, load_position_deletes, prune_data_files, prune_row_groups,
    stats_may_match, write_parquet_to_storage,
};
pub use partition::{
    apply_partition_transform, bucket_partition, i128_to_minimal_be_bytes, iceberg_bucket_hash,
    minimal_be_bytes_to_i128, murmur3_x86_32,
};
pub use scan::{ScalarValue, ScanFilter, ScanPlan, ScanRequest, TableScanBuilder};
