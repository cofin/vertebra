//! Multi-backend `ObjectStoreEngine` wrapping Apache `object_store`.

mod config;
mod digest;
mod engine;
mod error;
mod gcs_compose;
mod multipart;

pub use config::{BackendConfig, HttpTimeoutConfig, PutConditionalOptions, StoredObjectMeta};
pub(crate) use config::{select_http_client, validate_tls_profile_endpoint};
pub(crate) use digest::validate_expected_hex;
pub use engine::{ObjectStoreEngine, block_on_storage, runtime_handle};
pub use error::{ObjectStoreError, StorageError};
pub(crate) use multipart::MultipartCondition;
pub use multipart::MultipartUploadSession;
