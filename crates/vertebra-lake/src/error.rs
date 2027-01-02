//! Error types for the `vertebra-lake` lakehouse engine.

use thiserror::Error;
use vertebra_db::TransportError;

/// Unified error type across Parquet I/O, Iceberg, DuckLake, and projection operations.
#[derive(Debug, Error)]
pub enum LakeError {
    /// Requested namespace, table, snapshot, or object does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// Optimistic concurrency or transaction conflict during commit.
    #[error("commit conflict: {0}")]
    Conflict(String),
    /// Invalid or incompatible Arrow, Iceberg, or DuckLake schema.
    #[error("invalid schema: {0}")]
    InvalidSchema(String),
    /// Caller supplied an invalid argument or configuration value.
    #[error("invalid input: {0}")]
    InvalidInput(String),
    /// Requested lakehouse feature or format capability is not supported.
    #[error("unsupported operation: {0}")]
    Unsupported(String),
    /// Underlying `vertebra-storage` object store failure.
    #[error("storage error: {0}")]
    Storage(#[from] vertebra_storage::store::StorageError),
    /// Underlying Parquet reader or writer failure.
    #[error("parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    /// Underlying Arrow computation or IPC failure.
    #[error("arrow error: {0}")]
    Arrow(String),
    /// Catalog protocol, SQL metadata, or serialization failure.
    #[error("catalog error: {0}")]
    Catalog(String),
    /// Operation was cancelled via a [`vertebra_db::CancelHandle`].
    #[error("operation cancelled")]
    Cancelled,
    /// Underlying Avro manifest serialization or decoding failure.
    #[cfg(feature = "iceberg")]
    #[error("avro error: {0}")]
    Avro(String),
}

impl From<arrow_schema::ArrowError> for LakeError {
    fn from(err: arrow_schema::ArrowError) -> Self {
        Self::Arrow(err.to_string())
    }
}

impl From<serde_json::Error> for LakeError {
    fn from(err: serde_json::Error) -> Self {
        Self::Catalog(format!("JSON serialization error: {err}"))
    }
}

impl From<TransportError> for LakeError {
    fn from(err: TransportError) -> Self {
        match err {
            TransportError::Cancelled => Self::Cancelled,
            TransportError::InvalidConfig(msg) => Self::InvalidInput(msg),
            other => Self::Catalog(other.to_string()),
        }
    }
}

impl LakeError {
    /// Convert this [`LakeError`] into a [`TransportError`] for [`vertebra_db::ArrowStreamSource`].
    #[must_use]
    pub fn into_transport_error(self) -> TransportError {
        match self {
            Self::Cancelled => TransportError::Cancelled,
            Self::InvalidInput(msg) | Self::InvalidSchema(msg) => {
                TransportError::InvalidConfig(msg)
            }
            other => TransportError::Io(std::io::Error::other(other.to_string())),
        }
    }
}
