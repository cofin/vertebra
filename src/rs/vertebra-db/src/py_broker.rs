//! Shared SHM Arrow region naming and free-threaded build flag
//! for `vertebra-*` PyO3 database extensions.

use std::sync::atomic::{AtomicU64, Ordering};

/// `true` when compiled against a free-threaded Python interpreter (`Py_GIL_DISABLED`).
pub const FREE_THREADED: bool = cfg!(Py_GIL_DISABLED);

static SHM_NAME_SEQ: AtomicU64 = AtomicU64::new(1);

/// Generate a process-unique POSIX shared-memory name `<prefix><separator><pid><separator><seq>`.
///
/// The process id and sequence render as lowercase hex so names stay inside the macOS
/// 31-byte `PSHMNAMLEN` limit for long-lived processes.
pub fn next_shm_name(prefix: &str, separator: char) -> String {
    let seq = SHM_NAME_SEQ.fetch_add(1, Ordering::Relaxed);
    format!(
        "{prefix}{separator}{:x}{separator}{seq:x}",
        std::process::id()
    )
}
