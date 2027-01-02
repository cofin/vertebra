//! `vertebra-snowflake` crate and `vertebra.db.adapters.snowflake._native` PyO3 extension module.

pub mod arrow_ipc;
pub mod arrow_stream;
#[cfg(feature = "pyo3")]
pub mod async_client;
#[cfg(feature = "pyo3")]
pub mod async_cursor;
pub mod auth;
pub mod client;
pub mod codec;
pub mod config;
#[cfg(feature = "pyo3")]
pub mod cursor;
pub mod download;
pub mod errors;
pub mod rest_client;
pub mod rest_models;
#[cfg(feature = "pyo3")]
pub mod sync_client;
pub mod token;

pub use crate::arrow_ipc::{
    ChunkCompression, DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES, SnowflakeArrowShmStream,
    decompress_arrow_chunk, snowflake_schema_to_arrow,
};
pub use crate::arrow_stream::{
    SnowflakeArrowStream, SnowflakeCancelHandle, snowflake_error_to_transport,
};
pub use crate::auth::{KeyPairJwtSigner, PasswordSessionAuthenticator};
pub use crate::client::{DEFAULT_ARROW_SHM_THRESHOLD_ROWS, RequestCancelContext, SnowflakeClient};
pub use crate::config::{
    SnowflakeAuthConfig, SnowflakeClientConfig, SnowflakeRuntimeConfig, SnowflakeSessionContext,
};
pub use crate::download::{
    DownloadError, MAX_PRESIGNED_REDIRECTS, PRESIGNED_PREFETCH_CONCURRENCY, PresignedDownloader,
};
pub use crate::errors::SnowflakeError;
pub use crate::rest_client::SnowflakeRestClient;
pub use crate::token::{SnowflakeTokenSource, SnowflakeTokenType};

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;

#[cfg(feature = "pyo3")]
pub(crate) const SNOWFLAKE_COMPLETION_DRAINER_ATTR: &str = "_vertebra_snowflake_completion_drainer";

#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
pub fn _snowflake(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::runtime::configure_runtime(vertebra_db::runtime::RuntimeConfig {
        label: "snowflake",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    cursor::register(m)?;
    async_cursor::register(m)?;
    sync_client::register(m)?;
    async_client::register(m)?;
    m.add(
        "__all__",
        vec![
            "FREE_THREADED",
            "GIL_USED",
            "AsyncSnowflakeClient",
            "AsyncSnowflakeCursor",
            "SyncSnowflakeClient",
            "SyncSnowflakeCursor",
            "__version__",
        ],
    )?;
    Ok(())
}
