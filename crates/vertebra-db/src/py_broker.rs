//! Free-threaded build flag for `vertebra-*` PyO3 database extensions.

/// `true` when compiled against a free-threaded Python interpreter (`Py_GIL_DISABLED`).
pub const FREE_THREADED: bool = cfg!(Py_GIL_DISABLED);
