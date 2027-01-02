//! Concrete PostgreSQL Protocol 3.0 bounded `Portal` streaming (`Execute(max_rows)`, `PortalSuspended`, `TransactionScope` pinning).

#[cfg(feature = "pyo3")]
mod arrow_async;
#[cfg(feature = "pyo3")]
mod arrow_select;
mod arrow_stream;
mod row;

pub use self::arrow_stream::{ArrowPortalStream, PostgresArrowStream, postgres_error_to_transport};
pub use self::row::{Portal, PortalEvent};

#[cfg(feature = "pyo3")]
pub(crate) use self::arrow_async::{
    AsyncArrowCloseStart, AsyncArrowFetchStart, AsyncArrowPortalShared, UnopenedArrowPortalArgs,
};
#[cfg(feature = "pyo3")]
pub(crate) use self::arrow_select::execute_select_to_arrow;
pub(crate) use self::row::close_and_rollback_portal_on_conn;
