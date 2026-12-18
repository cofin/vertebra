//! Windows-specific wait/wake primitives (`WaitOnAddress`).
//!
//! Win32 `WaitOnAddress` / `WakeByAddressSingle` / `WakeByAddressAll` are strictly
//! **intra-process**: they key waiters on virtual addresses inside the calling process and
//! never wake a waiter in another process sharing the same mapped memory. To prevent
//! cross-process callers from hanging indefinitely on `INFINITE` or sleeping a full timeout
//! after a remote process updates a shared atomic, both wait functions cap each kernel
//! `WaitOnAddress` slice to [`CROSS_PROCESS_POLL_SLICE_MS`] and re-check the atomic word
//! between slices. Intra-process wakes still complete immediately via `WakeByAddress*`.

use core::sync::atomic::{AtomicU32, Ordering};
use std::io;
use std::time::{Duration, Instant};

use crate::sync::SyncError;
use windows_sys::Win32::Foundation::{ERROR_TIMEOUT, GetLastError};
use windows_sys::Win32::System::Threading::{WaitOnAddress, WakeByAddressAll, WakeByAddressSingle};

/// Maximum `WaitOnAddress` slice duration so cross-process SHM updates are observed promptly.
const CROSS_PROCESS_POLL_SLICE_MS: u32 = 1;

pub(crate) fn wait_on_address(word: &AtomicU32, expected: u32) -> Result<(), SyncError> {
    let expected_val = expected;
    loop {
        if word.load(Ordering::Acquire) != expected {
            return Ok(());
        }
        // SAFETY: `word` and `expected_val` are valid, 4-byte-aligned `u32`-sized values borrowed
        // for the duration of `WaitOnAddress`.
        let res = unsafe {
            WaitOnAddress(
                word as *const AtomicU32 as *const core::ffi::c_void,
                &expected_val as *const u32 as *const core::ffi::c_void,
                core::mem::size_of::<u32>(),
                CROSS_PROCESS_POLL_SLICE_MS,
            )
        };
        if res != 0 {
            return Ok(());
        }
        // SAFETY: `GetLastError` reads the calling thread's last-error value with no pointers.
        let err = unsafe { GetLastError() };
        if err == ERROR_TIMEOUT {
            continue;
        }
        return Err(SyncError::Syscall(io::Error::from_raw_os_error(err as i32)));
    }
}

pub(crate) fn wait_on_address_timeout(
    word: &AtomicU32,
    expected: u32,
    timeout: Duration,
) -> Result<bool, SyncError> {
    if timeout.is_zero() {
        return Ok(false);
    }
    let expected_val = expected;
    let deadline = Instant::now() + timeout;
    loop {
        if word.load(Ordering::Acquire) != expected {
            return Ok(true);
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(false);
        }
        let remaining_ms = (deadline - now).as_millis();
        let slice_ms = remaining_ms
            .min(u128::from(CROSS_PROCESS_POLL_SLICE_MS))
            .max(1) as u32;
        // SAFETY: `word` and `expected_val` are valid, 4-byte-aligned `u32`-sized values borrowed
        // for the duration of `WaitOnAddress`.
        let res = unsafe {
            WaitOnAddress(
                word as *const AtomicU32 as *const core::ffi::c_void,
                &expected_val as *const u32 as *const core::ffi::c_void,
                core::mem::size_of::<u32>(),
                slice_ms,
            )
        };
        if res != 0 {
            return Ok(true);
        }
        // SAFETY: `GetLastError` reads the calling thread's last-error value with no pointers.
        let err = unsafe { GetLastError() };
        if err == ERROR_TIMEOUT {
            continue;
        }
        return Err(SyncError::Syscall(io::Error::from_raw_os_error(err as i32)));
    }
}

pub(crate) fn wake_one(word: &AtomicU32) -> Result<(), SyncError> {
    // SAFETY: `word` points to a valid, 4-byte-aligned `AtomicU32` borrowed for this call.
    unsafe { WakeByAddressSingle(word as *const AtomicU32 as *const core::ffi::c_void) };
    Ok(())
}

pub(crate) fn wake_all(word: &AtomicU32) -> Result<(), SyncError> {
    // SAFETY: `word` points to a valid, 4-byte-aligned `AtomicU32` borrowed for this call.
    unsafe { WakeByAddressAll(word as *const AtomicU32 as *const core::ffi::c_void) };
    Ok(())
}
