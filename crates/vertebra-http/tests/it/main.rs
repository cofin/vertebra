//! Consolidated integration test binary for `vertebra-http`.

use std::sync::{LazyLock, Mutex as StdMutex, MutexGuard, PoisonError};

use vertebra_core::bridge::BatchBridge;

/// Process-wide lock serializing tests that share the global `BatchBridge` singleton.
///
/// `Dispatcher::new()` and `BridgeCorrelation::ensure_sink_registered` replace the
/// bridge's process-wide response and stream sinks, so every test that constructs a
/// bridge-mode dispatcher must hold this lock through [`lock_bridge`].
static BRIDGE_TEST_LOCK: LazyLock<StdMutex<()>> = LazyLock::new(|| StdMutex::new(()));

/// Exclusive access to the global `BatchBridge` sinks for the guard's lifetime.
pub struct BridgeTestGuard {
    _guard: MutexGuard<'static, ()>,
}

impl Drop for BridgeTestGuard {
    fn drop(&mut self) {
        if let Some(bridge) = BatchBridge::get() {
            bridge.clear_batch_response_sink();
            bridge.clear_response_sink();
            bridge.clear_stream_sink();
            bridge.clear_webtransport_sink();
        }
    }
}

/// Acquire [`BRIDGE_TEST_LOCK`], recovering it when a previous holder panicked.
///
/// Recovering from poison keeps one failing test from cascading into every later
/// bridge test; the guard's `Drop` clears the sinks the failed test left installed.
pub fn lock_bridge() -> BridgeTestGuard {
    BridgeTestGuard {
        _guard: BRIDGE_TEST_LOCK
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
    }
}

mod arrow_vre2_streaming;
mod assets_and_observability;
mod backpressure_streams;
mod broker_shm;
mod collector;
mod dispatcher;
mod grpc_wire;
mod h2_streaming_passthrough;
mod h2c_and_mtls;
mod hmr;
#[cfg(feature = "http3")]
mod http3_quic;
mod ingress_fastpath;
mod jwks_ingress;
mod mcp_discovery_bridge;
#[cfg(feature = "otel-otlp")]
mod otlp_export;
mod pubsub_broker;
mod realtime;
mod router;
mod server;
mod spsc_violation;
mod sse_hub;
mod streaming_body;
#[cfg(feature = "tls")]
mod tls;
mod ws_mount;
