//! RSGI 2.0 protocol, scope, asyncio binding, and sync binding module.

mod common;
pub mod http;
pub(crate) mod mount;
pub mod scope;
pub mod sync;

pyo3::create_exception!(
    vertebra._vertebra,
    RSGIProtocolError,
    pyo3::exceptions::PyRuntimeError,
    "Raised when an RSGI application violates protocol ordering or state rules."
);

pyo3::create_exception!(
    vertebra._vertebra,
    RSGIProtocolClosed,
    pyo3::exceptions::PyRuntimeError,
    "Raised when writing to an RSGI stream or WebSocket that is closed or aborted."
);

pyo3::create_exception!(
    vertebra._vertebra,
    RSGIReadError,
    pyo3::exceptions::PyRuntimeError,
    "Raised when reading an RSGI request body fails or has already ended."
);

pub use http::{RsgiHttpProtocol, RsgiHttpReader, RsgiHttpWriter, drive_rsgi_batch};
pub use scope::RsgiScope;
pub use sync::{
    RsgiSyncHttpProtocol, RsgiSyncHttpReader, RsgiSyncHttpWriter, drive_rsgi_sync_batch,
};
