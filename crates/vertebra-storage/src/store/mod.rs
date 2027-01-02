//! Multi-backend `ObjectStoreEngine` wrapping Apache `object_store`.

mod config;
mod digest;
mod engine;
mod gcs_compose;
mod multipart;

use thiserror::Error;

pub use config::{BackendConfig, HttpTimeoutConfig, PutConditionalOptions, StoredObjectMeta};
pub(crate) use config::{
    is_http_endpoint, redact_url_for_error, select_http_client, validate_object_path,
    validate_tls_profile_endpoint,
};
#[cfg(feature = "pyo3")]
pub(crate) use digest::validate_expected_hex;
pub use engine::{ObjectStoreEngine, block_on_storage, runtime_handle};
pub(crate) use multipart::MultipartCondition;
pub use multipart::{MultipartUploadSession, R2_UNIFORM_PART_SIZE, chunk_uniform_parts};

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("object already exists at '{path}': {message}")]
    AlreadyExists { path: String, message: String },
    #[error("precondition failed for '{path}': {message}")]
    Precondition { path: String, message: String },
    #[error("integrity check failed for '{path}' ({algorithm}): expected {expected}, got {actual}")]
    Integrity {
        path: String,
        algorithm: &'static str,
        expected: String,
        actual: String,
    },
    #[error("invalid argument: {0}")]
    InvalidInput(String),
    #[error("object_store error: {0}")]
    ObjectStore(object_store::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid storage URL '{0}': {1}")]
    InvalidUrl(String, String),
    #[error("signing error: {0}")]
    Signing(String),
    #[error("operation not supported: {0}")]
    NotSupported(String),
}

pub type ObjectStoreError = StorageError;

impl From<object_store::Error> for StorageError {
    fn from(err: object_store::Error) -> Self {
        match err {
            object_store::Error::AlreadyExists { path, source } => Self::AlreadyExists {
                path,
                message: source.to_string(),
            },
            object_store::Error::Precondition { path, source } => Self::Precondition {
                path,
                message: source.to_string(),
            },
            other => Self::ObjectStore(other),
        }
    }
}

impl StorageError {
    pub fn is_already_exists(&self) -> bool {
        matches!(
            self,
            Self::AlreadyExists { .. }
                | Self::ObjectStore(object_store::Error::AlreadyExists { .. })
        )
    }

    pub fn is_precondition(&self) -> bool {
        matches!(
            self,
            Self::Precondition { .. } | Self::ObjectStore(object_store::Error::Precondition { .. })
        )
    }

    pub fn is_integrity(&self) -> bool {
        matches!(self, Self::Integrity { .. })
    }
}
