//! Consolidated integration test binary for `vertebra-core`.

use std::sync::atomic::{AtomicUsize, Ordering};

mod broker;
#[cfg(feature = "gcp-auth")]
mod gcp_auth;
mod mpmc;
#[cfg(feature = "outbound-http")]
mod outbound_policy;
mod ring;
mod shm;
mod shm_streaming;

static SHM_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Generate a unique POSIX shared-memory segment name for concurrent integration tests.
pub(crate) fn unique_shm_name(prefix: &str) -> String {
    let seq = SHM_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{}-{seq}", std::process::id())
}

#[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Acquire the process-wide environment-variable mutation lock asynchronously.
#[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
pub(crate) async fn lock_env() -> tokio::sync::MutexGuard<'static, ()> {
    ENV_LOCK.lock().await
}

/// Acquire the process-wide environment-variable mutation lock synchronously.
#[cfg(feature = "gcp-auth")]
pub(crate) fn lock_env_blocking() -> tokio::sync::MutexGuard<'static, ()> {
    ENV_LOCK.blocking_lock()
}

/// RAII guard that mutates process environment variables while [`ENV_LOCK`] is held and restores
/// their previous values on drop.
#[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
pub(crate) struct EnvVarGuard<'a> {
    _lock: &'a tokio::sync::MutexGuard<'static, ()>,
    saved: Vec<(&'static str, Option<String>)>,
}

#[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
impl<'a> EnvVarGuard<'a> {
    pub(crate) fn set(
        lock: &'a tokio::sync::MutexGuard<'static, ()>,
        vars: &[(&'static str, Option<&str>)],
    ) -> Self {
        let mut saved = Vec::with_capacity(vars.len());
        for (key, val) in vars {
            saved.push((*key, std::env::var(key).ok()));
            // SAFETY: Caller holds `ENV_LOCK` via `lock` for the full lifetime of this guard.
            unsafe {
                match val {
                    Some(v) => std::env::set_var(key, v),
                    None => std::env::remove_var(key),
                }
            }
        }
        Self { _lock: lock, saved }
    }
}

#[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
impl Drop for EnvVarGuard<'_> {
    fn drop(&mut self) {
        for (key, prev) in self.saved.iter().rev() {
            // SAFETY: Caller holds `ENV_LOCK` via `_lock` across construction and drop.
            unsafe {
                match prev {
                    Some(v) => std::env::set_var(key, v),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}
