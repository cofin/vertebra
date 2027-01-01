//! PostgreSQL session state machine (`SessionHandle`), cancellation-safe `PendingSession` guard,
//! and authenticated `PostgresConnection` publication.

use crate::errors::PostgresError;

/// Pooler-aware prepared statement LRU cache and capability attestation (`crate::session::statements`).
#[path = "../statements.rs"]
pub mod statements;

/// Retained pipeline transaction/savepoint scopes (`crate::session::pipeline_scope`).
#[path = "../pipeline_scope.rs"]
pub mod pipeline_scope;
pub use self::pipeline_scope::PipelineScopeToken;

/// Generation-fenced PostgreSQL `CancelRequest` engine (`crate::session::cancel`).
#[path = "../cancel.rs"]
pub mod cancel;
pub use self::cancel::{
    CancelDisposition, CancelSecret, OperationGeneration, PostgresCancelHandle,
};

mod connect;
mod connection;
mod connection_copy;
mod connection_query;
mod connection_tx;
mod copy;
mod copy_sql;
mod deadline;
mod handle;
mod state;

pub use self::connect::{
    ClientBeginConnect, ClientConnectAttempt, ClientPendingSession, ConnectAttempt, PendingSession,
    establish_standalone_connection,
};
pub(crate) use self::connect::{dial_unix_socket, establish_postgres_connection};
pub(crate) use self::connection::ConnectionStream;
pub use self::connection::{
    AsyncConnectionIo, BackendKey, ExchangeState, NotificationEvent, PostgresConnection,
    TransactionStatus,
};
#[cfg(all(unix, feature = "pyo3"))]
pub(crate) use self::connection_query::{
    LoopCachedExchange, LoopPrepareOutcome, LoopReadStep, LoopWriteOutcome,
};
pub(crate) use self::copy_sql::validate_single_copy_sql;
pub use self::deadline::{CommandBudget, CommandDeadlineGuard};
pub use self::handle::SessionHandle;
#[cfg(feature = "pyo3")]
pub(crate) use self::state::CopyTaskCleanupGuard;
pub use self::state::SessionBacking;
pub(crate) use self::state::{
    CancelDialHook, CloseAction, CopySessionLease, OperationMeta, SessionAccess, SessionInner,
    SessionOperationGuard, SessionShared,
};

/// Default maximum materialized result / portal chunk byte budget (`64 MiB`).
pub const DEFAULT_MAX_RESULT_BYTES: usize = 64 * 1024 * 1024;

/// CockroachDB retryable serialization SQLSTATE (`40001`, `"restart transaction"`).
pub const CRDB_RETRY_SERIALIZATION: &str = "40001";

impl PostgresError {
    /// Return `true` when this error is a retryable serialization failure (`SQLSTATE 40001` / CockroachDB `"restart transaction"`).
    pub fn is_retryable_serialization(&self) -> bool {
        match self {
            Self::Server(err) => err.sqlstate == CRDB_RETRY_SERIALIZATION,
            Self::AfterCompletion { source, .. } | Self::PipelineValidation { source, .. } => {
                source.is_retryable_serialization()
            }
            Self::PipelineAborted(fail) => fail.first_error.is_retryable_serialization(),
            _ => false,
        }
    }
}
