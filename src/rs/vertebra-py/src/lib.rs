//! vertebra-py — PyO3 extension module for Vertebra.
//!
//! Exposes the batch FFI API, protocol scopes, native runners, and telemetry.

use pyo3::prelude::*;

pub mod agent;
pub mod asgi;
pub mod async_bridge;
pub mod broker;
pub mod db;
pub mod discovery;
pub mod errors;
pub mod file_io;
pub mod gcp_auth;
pub mod gcp_identity;
pub mod grpc;
pub mod headers;
pub mod http_client;
pub mod msgspec_bridge;
pub mod provider_stream;
pub mod queue_ring;
pub mod realtime;
pub mod request;
pub mod response;
pub mod router;
pub mod rsgi;
pub mod sse;
pub mod synthetic;
pub mod telemetry;
pub mod text;
pub mod transport;
pub mod vector;
pub mod webtransport;
pub mod webtransport_shm;
pub mod wsgi;

pub use agent::{SchemaDigestCache, classify_jsonrpc_frame};
pub use asgi::{
    AsgiProtocol, AsgiScope, AsgiScopeIterator, EmptyAwaitable, RequestTask, ValueAwaitable,
    active_request_tasks, drive_asgi_batch, drive_native_batch,
};
pub use async_bridge::{TaskAwaitable, TaskPanicError};
pub use broker::{
    BrokerAttachClient, BrokerAttachServer, BrokerEngineRegistry, BrokerStats, LeaseBroker,
    LeaseGrant, PartitionStats, ReclaimedLease, SharedCache, SharedCacheStats, StatementCache,
    StatementCacheStats, StatementPlan, pubsub_publish,
};
pub use db::{AlloyDBDialer, ArrowCursor, CloudSQLDialer};
pub use discovery::{discovery_publish, discovery_withdraw};
pub use gcp_auth::{
    PyAsyncGcpTokenCache, PyGcpTokenSnapshot, PySyncGcpTokenCache, gcp_http2_post_async,
    gcp_http2_post_sync,
};
pub use gcp_identity::{PyAsyncGcpIdTokenCache, PyGcpIdTokenSnapshot, PySyncGcpIdTokenCache};
pub use headers::{Headers, HeadersIterator};
pub use msgspec_bridge::{
    call_vectorcall, hydrate_one_vectorcall, hydrate_rows_vectorcall,
    instantiate_struct_vectorcall, orm_to_struct_vectorcall, pack_grpc_lpm_frame,
};
pub use queue_ring::SharedQueue;
pub use request::{Request, RequestBatch, RequestBatchIterator, parse_multipart_body};
pub use response::Response;
pub use router::{PyRouteMatchResult, PyRouter, normalize_request_path_py};
pub use rsgi::{RsgiHttpProtocol, RsgiScope, RsgiTransport, drive_rsgi_batch};
pub use telemetry::{
    JWTGuard, LogSink, RateLimiter, format_traceparent, parse_traceparent, sanitize_sql,
};
pub use webtransport::{
    WebTransportRecvStream, WebTransportSendStream, WebTransportSession, WebTransportStream,
    register_webtransport_handler,
};
pub use wsgi::{
    WsgiEnviron, WsgiEnvironIterator, WsgiFileWrapper, WsgiInput, WsgiStartResponse,
    drive_wsgi_batch, run_wsgi_callable, shutdown_wsgi_executor,
};

/// Whether this build targets free-threaded Python (3.14t+).
#[cfg(Py_GIL_DISABLED)]
pub const FREE_THREADED: bool = true;
#[cfg(not(Py_GIL_DISABLED))]
pub const FREE_THREADED: bool = false;

/// The `_vertebra` native extension module.
#[pymodule(gil_used = false)]
#[pyo3(name = "_vertebra")]
pub fn pymodule_init(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_core::py_async::configure_runtime(vertebra_core::py_async::RuntimeConfig {
        label: "py",
        default_workers: None,
        max_blocking_threads: None,
    });
    populate_vertebra_module(m)
}

fn populate_vertebra_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add("STREAM_FLAG_STREAMING", vertebra_core::ipc::FLAG_STREAMING)?;
    m.add("STREAM_FLAG_FINAL", vertebra_core::ipc::FLAG_FINAL)?;
    m.add("STREAM_FLAG_ERROR", vertebra_core::ipc::FLAG_ERROR)?;
    m.add(
        "STREAM_FLAG_HEADERS_SENT",
        vertebra_core::ipc::FLAG_HEADERS_SENT,
    )?;
    m.add("STREAM_FLAG_TRAILERS", vertebra_core::ipc::FLAG_TRAILERS)?;
    m.add(
        "DISCOVERY_HANDLER_ID",
        vertebra_core::router::DISCOVERY_HANDLER_ID,
    )?;
    m.add(
        "MOUNT_HANDLER_BASE",
        vertebra_core::router::MOUNT_HANDLER_BASE,
    )?;

    m.add_class::<router::PyRouter>()?;
    m.add_class::<router::PyRouteMatchResult>()?;
    m.add_function(wrap_pyfunction!(router::normalize_request_path_py, m)?)?;

    m.add_class::<request::Request>()?;
    m.add_function(wrap_pyfunction!(request::parse_multipart_body, m)?)?;
    m.add_class::<headers::Headers>()?;
    m.add_class::<headers::HeadersIterator>()?;
    m.add_class::<response::Response>()?;
    m.add_class::<transport::TestResponseSink>()?;
    m.add_class::<response::RawJsonResponse>()?;
    m.add_class::<response::RawMsgPackResponse>()?;
    m.add_class::<request::RequestBatch>()?;
    m.add_class::<request::RequestBatchIterator>()?;
    m.add_class::<asgi::AsgiScope>()?;
    m.add_class::<asgi::AsgiScopeIterator>()?;
    m.add_class::<asgi::AsgiProtocol>()?;
    m.add_class::<asgi::RequestTask>()?;
    m.add_class::<asgi::channel::AsgiStreamChannel>()?;
    m.add_function(wrap_pyfunction!(asgi::channel::encode_sse_message, m)?)?;
    m.add_class::<asgi::EmptyAwaitable>()?;
    m.add_class::<asgi::ValueAwaitable>()?;
    m.add_class::<wsgi::WsgiEnviron>()?;
    m.add_class::<wsgi::WsgiEnvironIterator>()?;
    m.add_class::<wsgi::WsgiInput>()?;
    m.add_class::<wsgi::WsgiFileWrapper>()?;
    m.add_class::<wsgi::WsgiStartResponse>()?;
    m.add_class::<wsgi::runner::mount::WsgiMountCapture>()?;
    m.add_class::<rsgi::RsgiScope>()?;
    m.add_class::<rsgi::RsgiHttpProtocol>()?;
    m.add_class::<rsgi::RsgiTransport>()?;
    m.add_class::<rsgi::mount::RsgiMountProtocol>()?;
    m.add_class::<rsgi::mount::RsgiMountTransport>()?;
    m.add_class::<telemetry::LogSink>()?;
    m.add_class::<telemetry::JWTGuard>()?;
    m.add_class::<telemetry::RateLimiter>()?;
    m.add_class::<telemetry::SpanBuffer>()?;
    m.add_class::<broker::BrokerAttachClient>()?;
    m.add_class::<broker::BrokerAttachServer>()?;
    m.add_class::<broker::BrokerEngineRegistry>()?;
    m.add_class::<broker::LeaseGrant>()?;
    m.add_class::<broker::BrokerStats>()?;
    m.add_class::<broker::LeaseBroker>()?;
    m.add_class::<broker::PartitionStats>()?;
    m.add_class::<broker::ReclaimedLease>()?;
    m.add_class::<broker::StatementPlan>()?;
    m.add_class::<broker::StatementCacheStats>()?;
    m.add_class::<broker::StatementCache>()?;
    m.add_class::<broker::SharedCacheStats>()?;
    m.add_class::<broker::SharedCache>()?;
    m.add_class::<queue_ring::SharedQueue>()?;
    m.add_function(wrap_pyfunction!(broker::stable_hash64, m)?)?;
    m.add_function(wrap_pyfunction!(broker::pubsub_publish, m)?)?;
    m.add_function(wrap_pyfunction!(discovery::discovery_publish, m)?)?;
    m.add_function(wrap_pyfunction!(discovery::discovery_withdraw, m)?)?;
    realtime::register(m)?;
    sse::register(m)?;
    m.add_class::<agent::SchemaDigestCache>()?;

    // Agentic JSON-RPC fastpath
    m.add_function(wrap_pyfunction!(agent::classify_jsonrpc_frame, m)?)?;

    // Vectorized batch API
    m.add_function(wrap_pyfunction!(transport::init_transport, m)?)?;
    m.add_function(wrap_pyfunction!(transport::reset_transport_mode, m)?)?;
    m.add_function(wrap_pyfunction!(transport::get_batch, m)?)?;
    m.add_function(wrap_pyfunction!(transport::submit_batch_raw, m)?)?;
    m.add_function(wrap_pyfunction!(transport::max_stream_frame_payload, m)?)?;
    m.add_function(wrap_pyfunction!(transport::submit_stream_frame, m)?)?;
    m.add_function(wrap_pyfunction!(transport::set_stream_sink_py, m)?)?;
    m.add_function(wrap_pyfunction!(transport::is_shm_transport, m)?)?;
    m.add_function(wrap_pyfunction!(transport::stream_register_async, m)?)?;
    m.add_function(wrap_pyfunction!(transport::stream_wait_credit, m)?)?;
    m.add_function(wrap_pyfunction!(transport::stream_unregister, m)?)?;
    m.add_function(wrap_pyfunction!(transport::stream_is_closed, m)?)?;

    // SHM async helpers
    m.add_function(wrap_pyfunction!(transport::get_request_notify_fd, m)?)?;
    m.add_function(wrap_pyfunction!(transport::clear_request_notification, m)?)?;
    m.add_function(wrap_pyfunction!(transport::prepare_request_sleep, m)?)?;
    m.add_function(wrap_pyfunction!(transport::cancel_request_sleep, m)?)?;
    m.add_function(wrap_pyfunction!(
        transport::cancel_and_clear_request_sleep,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(transport::try_get_batch, m)?)?;
    m.add_function(wrap_pyfunction!(wsgi::run_wsgi_callable, m)?)?;
    m.add_function(wrap_pyfunction!(wsgi::drive_wsgi_batch, m)?)?;
    m.add_function(wrap_pyfunction!(wsgi::shutdown_wsgi_executor, m)?)?;
    m.add_function(wrap_pyfunction!(asgi::drive_asgi_batch, m)?)?;
    m.add_function(wrap_pyfunction!(asgi::drive_native_batch, m)?)?;
    m.add_function(wrap_pyfunction!(asgi::active_request_tasks, m)?)?;
    m.add_function(wrap_pyfunction!(rsgi::drive_rsgi_batch, m)?)?;

    // Telemetry helpers
    m.add_function(wrap_pyfunction!(telemetry::parse_traceparent, m)?)?;
    m.add_function(wrap_pyfunction!(telemetry::format_traceparent, m)?)?;
    m.add_function(wrap_pyfunction!(telemetry::sanitize_sql, m)?)?;
    m.add_function(wrap_pyfunction!(telemetry::new_span_id, m)?)?;
    m.add_function(wrap_pyfunction!(telemetry::new_trace_ids, m)?)?;
    m.add_function(wrap_pyfunction!(telemetry::has_trace_header, m)?)?;

    // Zero-copy msgspec, gRPC LPM, and vectorcall hydration helpers
    m.add_function(wrap_pyfunction!(
        msgspec_bridge::instantiate_struct_vectorcall,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(msgspec_bridge::call_vectorcall, m)?)?;
    m.add_function(wrap_pyfunction!(msgspec_bridge::hydrate_one_vectorcall, m)?)?;
    m.add_function(wrap_pyfunction!(
        msgspec_bridge::hydrate_rows_vectorcall,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        msgspec_bridge::orm_to_struct_vectorcall,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(msgspec_bridge::pack_grpc_lpm_frame, m)?)?;
    m.add_class::<grpc::GrpcResponseStream>()?;
    m.add_function(wrap_pyfunction!(grpc::grpc_timeout_seconds, m)?)?;

    // Native database dialers, wire codecs, and SHM Arrow IPC cursors
    async_bridge::register(m)?;
    errors::register(m)?;
    gcp_auth::register(m)?;
    gcp_identity::register(m)?;
    http_client::register(m)?;
    provider_stream::register(m)?;
    db::register_db_bindings(m)?;
    vector::register_vector_bindings(m)?;
    text::register(m)?;
    webtransport::register(m)?;

    Ok(())
}

#[cfg(test)]
pub(crate) fn ensure_embedded_vertebra_module(py: Python<'_>) {
    static EMBEDDED_INIT: pyo3::sync::PyOnceLock<()> = pyo3::sync::PyOnceLock::new();
    let _ = EMBEDDED_INIT.get_or_init(py, || {
        if py.import("vertebra._vertebra").is_ok() {
            return;
        }
        let sys_modules = py
            .import("sys")
            .and_then(|s| s.getattr("modules"))
            .expect("sys.modules");
        let pkg = match py.import("vertebra") {
            Ok(pkg) => pkg,
            Err(_) => {
                let stub = PyModule::new(py, "vertebra").expect("vertebra pkg");
                stub.setattr("__path__", pyo3::types::PyList::empty(py))
                    .expect("vertebra __path__");
                sys_modules
                    .set_item("vertebra", &stub)
                    .expect("register vertebra");
                stub
            }
        };
        let core = PyModule::new(py, "vertebra._vertebra").expect("core mod");
        populate_vertebra_module(&core).expect("init embedded _vertebra");
        pkg.setattr("_vertebra", &core).expect("attach _vertebra");
        sys_modules
            .set_item("vertebra._vertebra", &core)
            .expect("register _vertebra");
    });
}
