//! Process environment variable serialization and RAII restoration for in-process tests.

use std::ffi::{OsStr, OsString};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

/// Process-wide mutex serializing environment variable mutations across test threads.
pub static ENV_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

/// RAII guard that acquires [`ENV_LOCK`], applies environment updates, and restores prior values on drop.
pub struct EnvGuard {
    _lock: MutexGuard<'static, ()>,
    saved: Vec<(OsString, Option<OsString>)>,
}

impl EnvGuard {
    /// Acquire [`ENV_LOCK`] and set each `(key, value)` pair, restoring prior values on drop.
    #[must_use]
    pub fn set<K, V, I>(pairs: I) -> Self
    where
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
        I: IntoIterator<Item = (K, V)>,
    {
        let lock = ENV_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        let mut saved = Vec::new();
        for (k, v) in pairs {
            let key = k.as_ref().to_os_string();
            let prev = std::env::var_os(&key);
            // SAFETY: ENV_LOCK serializes all test-side environment mutations in this process.
            unsafe {
                std::env::set_var(&key, v.as_ref());
            }
            saved.push((key, prev));
        }
        Self { _lock: lock, saved }
    }

    /// Acquire [`ENV_LOCK`] and remove each key, restoring prior values on drop.
    #[must_use]
    pub fn remove<K, I>(keys: I) -> Self
    where
        K: AsRef<OsStr>,
        I: IntoIterator<Item = K>,
    {
        let lock = ENV_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        let mut saved = Vec::new();
        for k in keys {
            let key = k.as_ref().to_os_string();
            let prev = std::env::var_os(&key);
            // SAFETY: ENV_LOCK serializes all test-side environment mutations in this process.
            unsafe {
                std::env::remove_var(&key);
            }
            saved.push((key, prev));
        }
        Self { _lock: lock, saved }
    }

    /// Acquire [`ENV_LOCK`] and apply mixed sets (`Some`) and removals (`None`), restoring prior values on drop.
    #[must_use]
    pub fn with_updates<K, V, I>(updates: I) -> Self
    where
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
        I: IntoIterator<Item = (K, Option<V>)>,
    {
        let lock = ENV_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        let mut saved = Vec::new();
        for (k, v) in updates {
            let key = k.as_ref().to_os_string();
            let prev = std::env::var_os(&key);
            // SAFETY: ENV_LOCK serializes all test-side environment mutations in this process.
            unsafe {
                match v {
                    Some(val) => std::env::set_var(&key, val.as_ref()),
                    None => std::env::remove_var(&key),
                }
            }
            saved.push((key, prev));
        }
        Self { _lock: lock, saved }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, prev) in self.saved.drain(..).rev() {
            // SAFETY: ENV_LOCK is still held until `_lock` drops after this loop.
            unsafe {
                match prev {
                    Some(val) => std::env::set_var(&key, val),
                    None => std::env::remove_var(&key),
                }
            }
        }
    }
}
