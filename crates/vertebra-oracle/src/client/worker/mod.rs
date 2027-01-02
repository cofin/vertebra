//! Per-connection Oracle worker split into break-handle, session, handle, and unit tests.

mod break_handle;
mod handle;
mod session;
#[cfg(test)]
mod tests;

pub use break_handle::OracleBreakHandle;
pub use handle::OracleWorkerHandle;
#[cfg(test)]
pub(crate) use session::{
    PendingSessionless, ReplyChannel, WorkerEnvelope, build_out_binds_payload, command_may_open_txn,
};
pub use session::{WorkerCommand, WorkerReply};
#[cfg(feature = "pyo3")]
pub(crate) use session::{normalize_transaction_priority, validate_sessionless_txid};
