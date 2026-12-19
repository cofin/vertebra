//! Sync completion queue runtime bridge and hoisted `vertebra-db` lease re-exports for `vertebra-sybase`.

/// Event-loop attribute name used by `vertebra.db.adapters.sybase._native` to attach its independent
/// `AsyncCompletionQueue` drainer without colliding with sibling extensions.
pub const SYBASE_COMPLETION_DRAINER_ATTR: &str = "_vertebra_sybase_completion_drainer";

pub use vertebra_db::py_async::run_sync_with_completion_queue;
pub use vertebra_db::{LeaseGuard, LeaseSlot};
