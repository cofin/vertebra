//! Pure-Rust synchronization helpers shared across database driver crates.

use std::sync::{Mutex, MutexGuard, PoisonError};

/// Acquire a state mutex, recovering the inner guard if a previous holder panicked.
pub fn lock_state<S>(state: &Mutex<S>) -> MutexGuard<'_, S> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::lock_state;

    #[test]
    fn lock_state_recovers_from_poison() {
        let mutex = Arc::new(Mutex::new(42_i64));
        let poisoned = Arc::clone(&mutex);
        let _ = std::thread::spawn(move || {
            let mut guard = poisoned.lock().expect("initial lock");
            *guard = 99;
            panic!("intentional poison");
        })
        .join();
        assert!(mutex.is_poisoned());
        assert_eq!(*lock_state(&mutex), 99);
    }
}
