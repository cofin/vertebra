//! Lazy ASGI 3.0 scope, awaitables, HTTP protocol, response finalization, and batch drivers.

pub mod awaitables;
pub mod batch;
pub(crate) mod channel;
pub mod finalize;
pub mod protocol;
pub mod request_task;
pub mod scope;

pub use awaitables::{EmptyAwaitable, ValueAwaitable, get_empty_awaitable};
pub(crate) use batch::{
    BatchTargets, LoopExecutionMode, classify_loop_mode, collect_batch_targets,
};
pub use batch::{drive_asgi_batch, drive_native_batch};
#[cfg(test)]
pub(crate) use finalize::ERROR_500_BODY;
pub(crate) use finalize::{
    AppExceptionContext, FlushedProtocolResponse, PreparedRawBody, ProtocolFinalizer,
    log_app_exception,
};
pub use protocol::AsgiProtocol;
pub(crate) use protocol::encode_py_headers_into;
pub use request_task::{RequestTask, active_request_tasks};
pub(crate) use request_task::{
    RequestTaskScope, decrement_active_request_tasks, increment_active_request_tasks,
};
pub(crate) use scope::mark_immortal_if_supported;
pub use scope::{AsgiScope, AsgiScopeIterator, KNOWN_KEYS, known_key_index};
