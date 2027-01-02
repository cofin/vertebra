//! vertebra-http: Native HTTP server, router, and batch collector.
//!
//! Free-threaded Python (3.14t) detection lives in the `vertebra-py` crate
//! as `vertebra_py::FREE_THREADED` — it is the only crate in the workspace
//! that currently needs to branch on `#[cfg(Py_GIL_DISABLED)]`. HTTP-level
//! code does not vary across GIL / free-threaded builds; if that changes,
//! mirror the constant here via `pyo3-build-config`.

pub mod access_log;
pub mod asgi_ws;
pub mod assets;
pub mod backpressure;
pub mod batcher;
pub mod body;
pub mod compression;
pub mod config;
pub mod cors;
mod dev_proxy;
pub mod discovery;
pub mod dispatcher;
pub mod grpc;
pub mod h2c;
pub mod health;
pub mod hmr;
pub mod http3;
pub mod jwks;
pub use vertebra_core::multipart;
#[cfg(feature = "otel-otlp")]
pub mod otlp;
pub mod payload;
pub mod profile;
pub mod pubsub;
pub mod realtime;
pub mod response;
pub use vertebra_core::router as routing;
pub mod server;
pub mod sse;
pub mod tls;
#[cfg(feature = "http3")]
pub mod webtransport;
pub mod workers;
pub mod ws_mount;
#[cfg(feature = "http3")]
pub(crate) mod wt_shm;
pub mod zpages;

pub use access_log::RequestLoggingOffloadConfig;
pub use backpressure::OwnedAdmissionPermit;
pub use batcher::{Batch, BatchLimit, PendingRequest, RequestBatcher};
pub use body::{
    BoxBody, BoxError, PermitGuardBody, ResponseBody, StreamingBody, boxed_body, full_body,
    stream_body,
};
pub use config::AllowedHostsOffloadConfig;
pub use dispatcher::correlation::{CorrelationId, InFlightRequests};
pub use jwks::{JwksConfig, JwksError, JwksVerifier, VerifiedJwtIngress};
pub use routing::{HandlerId, RouteTable, Router, RouterError};
pub use server::{StreamingRequestContext, StreamingService, StreamingServiceMount};
pub use tls::ProxyHeadersOffloadConfig;
