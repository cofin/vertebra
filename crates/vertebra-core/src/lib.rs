//! Core IPC primitives and shared types for Vertebra.
//!
//! This crate provides foundational types and protocols used across the
//! Vertebra ecosystem for zero-copy inter-process communication.

pub mod blocking_lane;
pub mod bridge;
pub mod broker;
pub mod broker_attach;
pub mod buffer;
pub mod channel;
pub mod cleanup;
pub mod dbrpc;
#[cfg(feature = "gcp-auth")]
pub mod gcp_auth;
#[cfg(feature = "gcp-auth")]
pub mod gcp_identity;
pub mod grpc;
pub mod id;
pub mod ipc;
pub mod logger;
#[cfg(feature = "multipart")]
pub mod multipart;
pub mod notify;
#[cfg(feature = "outbound-http")]
pub mod outbound;
pub mod platform;
pub mod process;
pub mod proto;
pub mod protocol;
#[cfg(feature = "pyo3")]
pub mod py_async;
#[cfg(feature = "pyo3")]
pub mod py_buffer;
pub mod realtime;
pub mod router;
#[cfg(feature = "runtime")]
pub mod runtime;
pub mod shm;
pub mod sigv4;
pub mod sse_control;
pub mod sync;
pub mod telemetry;
pub mod text;
pub mod tiered_ring;
pub mod tls;
pub mod transport;
pub mod util;
pub mod vector;
pub mod webtransport_ipc;
#[cfg(test)]
mod wire_proptests;

// Re-exports for ergonomics
pub use bridge::{
    BatchBridge, BridgeResponse, ResponseSink, ResponseStreamFrame, StreamDelivery, StreamSink,
    TryStreamDelivery, TryStreamSink,
};
pub use broker::{
    BrokerError, LeaseGrant, LeaseSlot, LeaseState, LeaseTableStats, MAX_POOL_PARTITIONS,
    PoolPartitionSpec, ReclaimedLease, ShmLeaseTable, ShmStatementCache, StatementCacheStats,
    StatementPlanEntry, StatementSlot, stable_hash64,
};
pub use broker_attach::{AttachError, AttachServerHandle, BrokerAttachClient, BrokerAttachServer};
pub use buffer::CacheLine;
pub use channel::{MpmcSlotView, SlotView};
pub use notify::{AsyncCompletionQueue, Notifier, SyncCompletionQueue};
pub use shm::{PeerAuthPolicy, ShmBackingKind};
pub use tls::{TlsProfile, TlsProfileParseError};
pub use transport::ring_pair::{RingPair, TieredRingSet};
pub use transport::{BatchSnapshot, InProcessRequest, TransportError, TransportNode};
