//! Concrete PostgreSQL Protocol 3.0 bounded `Portal` streaming (`Execute(max_rows)`, `PortalSuspended`, `TransactionScope` pinning).

mod arrow_async;
mod arrow_select;
mod arrow_stream;
mod row;

pub use self::arrow_stream::ArrowPortalStream;
pub use self::row::{Portal, PortalEvent};

pub(crate) use self::arrow_async::{
    AsyncArrowCloseStart, AsyncArrowFetchStart, AsyncArrowPortalShared, UnopenedArrowPortalArgs,
};
pub(crate) use self::arrow_select::execute_select_to_arrow;
pub(crate) use self::row::close_and_rollback_portal_on_conn;
