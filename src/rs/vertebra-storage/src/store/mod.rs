//! Multi-backend `ObjectStoreEngine` wrapping Apache `object_store`.

mod config;
mod digest;
mod engine;
mod error;
mod gcs_compose;
mod multipart;

pub use config::{BackendConfig, PutConditionalOptions, StoredObjectMeta};
pub(crate) use config::{build_strict_tls_reqwest_client, validate_tls_profile_endpoint};
pub(crate) use digest::validate_expected_hex;
pub use engine::{ObjectStoreEngine, block_on_storage, runtime_handle};
pub use error::{ObjectStoreError, StorageError};
pub use multipart::MultipartUploadSession;
