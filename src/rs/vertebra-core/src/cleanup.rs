//! Async-signal-safe owned shared-memory registry and stale segment reaping.

use core::cell::UnsafeCell;
use core::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicUsize, Ordering};
use std::sync::Mutex;

/// Maximum number of owned shared-memory segments tracked in the lock-free async-signal-safe table.
pub const MAX_OWNED_SEGMENTS: usize = 256;
/// Upper bound for configurable tracked owned shared-memory segments.
pub const MAX_CONFIGURABLE_TRACKED_SEGMENTS: usize = 4096;

const MAX_SEGMENT_NAME_BYTES: usize = 256;

const SLOT_EMPTY: u8 = 0;
const SLOT_WRITING: u8 = 1;
const SLOT_ACTIVE: u8 = 2;
const SLOT_UNLINKING: u8 = 3;

#[cfg(windows)]
fn is_windows_temp_vtb_path(name: &str) -> bool {
    if name.contains('\0') {
        return false;
    }
    let path = std::path::Path::new(name);
    let Some(file_name) = path.file_name().and_then(|f| f.to_str()) else {
        return false;
    };
    let Some(rest) = file_name.strip_prefix("vtb-") else {
        return false;
    };
    if rest.is_empty() || rest.contains('/') || rest.contains('\\') {
        return false;
    }
    path.parent()
        .is_some_and(|parent| parent == std::env::temp_dir().as_path())
}

fn is_valid_owned_name(name: &str) -> bool {
    let raw = name.as_bytes();
    if raw.is_empty() || raw.len() >= MAX_SEGMENT_NAME_BYTES || raw.contains(&0) {
        return false;
    }
    if raw.starts_with(b"/") {
        return true;
    }
    #[cfg(windows)]
    if name.starts_with(r"Local\") || is_windows_temp_vtb_path(name) {
        return true;
    }
    false
}

struct OwnedSegmentSlot {
    state: AtomicU8,
    len: AtomicU16,
    bytes: UnsafeCell<[u8; MAX_SEGMENT_NAME_BYTES]>,
}

impl OwnedSegmentSlot {
    const fn new() -> Self {
        Self {
            state: AtomicU8::new(SLOT_EMPTY),
            len: AtomicU16::new(0),
            bytes: UnsafeCell::new([0u8; MAX_SEGMENT_NAME_BYTES]),
        }
    }
}

// SAFETY: `OwnedSegmentSlot` synchronizes every read/write of `len` and `bytes`
// behind atomic state transitions (`SLOT_EMPTY` -> `SLOT_WRITING` -> `SLOT_ACTIVE` -> `SLOT_UNLINKING`).
unsafe impl Sync for OwnedSegmentSlot {}

static OWNED_SEGMENTS: [OwnedSegmentSlot; MAX_OWNED_SEGMENTS] =
    [const { OwnedSegmentSlot::new() }; MAX_OWNED_SEGMENTS];
static MAX_TRACKED_SEGMENTS: AtomicUsize = AtomicUsize::new(MAX_OWNED_SEGMENTS);
static OVERFLOW_OWNED_SEGMENTS: Mutex<Vec<String>> = Mutex::new(Vec::new());
static OVERFLOW_COUNT: AtomicUsize = AtomicUsize::new(0);
static OVERFLOW_LOGGED: AtomicBool = AtomicBool::new(false);

/// Configure the process-wide tracked owned-segment limit (`1..=MAX_CONFIGURABLE_TRACKED_SEGMENTS`).
pub fn set_max_tracked_segments(limit: usize) -> Result<(), usize> {
    if limit == 0 || limit > MAX_CONFIGURABLE_TRACKED_SEGMENTS {
        return Err(MAX_CONFIGURABLE_TRACKED_SEGMENTS);
    }
    MAX_TRACKED_SEGMENTS.store(limit, Ordering::Release);
    Ok(())
}

/// Return the currently configured tracked owned-segment limit.
pub fn max_tracked_segments() -> usize {
    MAX_TRACKED_SEGMENTS.load(Ordering::Acquire)
}

/// Return the current count of tracked owned shared-memory segments across fixed and overflow storage.
pub fn tracked_segment_count() -> usize {
    let fixed = OWNED_SEGMENTS
        .iter()
        .filter(|slot| slot.state.load(Ordering::Acquire) != SLOT_EMPTY)
        .count();
    fixed.saturating_add(OVERFLOW_COUNT.load(Ordering::Acquire))
}

/// Register a named shared-memory segment or overflow backing owned by this process for cleanup.
pub fn register_owned(name: &str) {
    if !is_valid_owned_name(name) {
        return;
    }
    let raw = name.as_bytes();

    let limit = MAX_TRACKED_SEGMENTS.load(Ordering::Acquire);
    let mut non_empty_fixed = 0usize;

    for slot in &OWNED_SEGMENTS {
        let state = slot.state.load(Ordering::Acquire);
        if state != SLOT_EMPTY {
            non_empty_fixed += 1;
        }
        if slot
            .state
            .compare_exchange(
                SLOT_ACTIVE,
                SLOT_WRITING,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            let cur_len = slot.len.load(Ordering::Relaxed) as usize;
            // SAFETY: Holding `SLOT_WRITING` gives exclusive access to `slot.bytes`.
            let same = cur_len == raw.len()
                && unsafe {
                    core::slice::from_raw_parts(slot.bytes.get().cast::<u8>(), cur_len) == raw
                };
            slot.state.store(SLOT_ACTIVE, Ordering::Release);
            if same {
                return;
            }
        }
    }

    if OVERFLOW_COUNT.load(Ordering::Acquire) > 0
        && let Ok(overflow) = OVERFLOW_OWNED_SEGMENTS.lock()
        && overflow.iter().any(|existing| existing == name)
    {
        return;
    }

    let overflow_count = OVERFLOW_COUNT.load(Ordering::Acquire);
    if non_empty_fixed.saturating_add(overflow_count) < limit {
        if non_empty_fixed < MAX_OWNED_SEGMENTS {
            for slot in &OWNED_SEGMENTS {
                if slot
                    .state
                    .compare_exchange(
                        SLOT_EMPTY,
                        SLOT_WRITING,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    // SAFETY: Holding `SLOT_WRITING` gives exclusive access to `slot.bytes`.
                    unsafe {
                        let buf = &mut *slot.bytes.get();
                        buf[..raw.len()].copy_from_slice(raw);
                        buf[raw.len()] = 0;
                    }
                    slot.len.store(raw.len() as u16, Ordering::Relaxed);
                    slot.state.store(SLOT_ACTIVE, Ordering::Release);
                    return;
                }
            }
        }

        if limit > MAX_OWNED_SEGMENTS
            && let Ok(mut overflow) = OVERFLOW_OWNED_SEGMENTS.lock()
        {
            if overflow.iter().any(|existing| existing == name) {
                return;
            }
            let current_fixed = OWNED_SEGMENTS
                .iter()
                .filter(|slot| slot.state.load(Ordering::Acquire) != SLOT_EMPTY)
                .count();
            if current_fixed.saturating_add(overflow.len()) < limit {
                overflow.push(name.to_owned());
                OVERFLOW_COUNT.store(overflow.len(), Ordering::Release);
                return;
            }
        }
    }

    if !OVERFLOW_LOGGED.swap(true, Ordering::Relaxed) {
        eprintln!(
            "vertebra-core: owned SHM cleanup table full ({limit} entries); skipping registration for {name}"
        );
    }
}

/// Remove a previously registered owned shared-memory segment from process cleanup.
pub fn unregister_owned(name: &str) {
    if !is_valid_owned_name(name) {
        return;
    }
    let raw = name.as_bytes();

    for slot in &OWNED_SEGMENTS {
        if slot
            .state
            .compare_exchange(
                SLOT_ACTIVE,
                SLOT_WRITING,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            let cur_len = slot.len.load(Ordering::Relaxed) as usize;
            // SAFETY: Holding `SLOT_WRITING` gives exclusive access to `slot.bytes`.
            let matches = cur_len == raw.len()
                && unsafe {
                    core::slice::from_raw_parts(slot.bytes.get().cast::<u8>(), cur_len) == raw
                };
            if matches {
                slot.len.store(0, Ordering::Relaxed);
                slot.state.store(SLOT_EMPTY, Ordering::Release);
            } else {
                slot.state.store(SLOT_ACTIVE, Ordering::Release);
            }
        }
    }

    if OVERFLOW_COUNT.load(Ordering::Acquire) > 0
        && let Ok(mut overflow) = OVERFLOW_OWNED_SEGMENTS.lock()
    {
        if let Some(pos) = overflow.iter().position(|entry| entry == name) {
            overflow.swap_remove(pos);
        }
        OVERFLOW_COUNT.store(overflow.len(), Ordering::Release);
    }
}

/// Unlink overflow owned segments tracked outside the fixed async-signal-safe table.
pub fn cleanup_overflow() {
    let entries = match OVERFLOW_OWNED_SEGMENTS.lock() {
        Ok(mut overflow) => {
            let drained = core::mem::take(&mut *overflow);
            OVERFLOW_COUNT.store(0, Ordering::Release);
            drained
        }
        Err(_) => return,
    };

    #[cfg(unix)]
    for name in entries {
        let Ok(cstr) = std::ffi::CString::new(name.as_str()) else {
            continue;
        };
        if name.starts_with("/tmp/vtb-") {
            // SAFETY: `cstr` is a valid NUL-terminated path.
            unsafe {
                let _ = libc::unlink(cstr.as_ptr());
            }
        } else {
            // SAFETY: `cstr` is a valid NUL-terminated POSIX SHM name.
            unsafe {
                let _ = libc::shm_unlink(cstr.as_ptr());
            }
        }
    }
    #[cfg(windows)]
    for name in entries {
        if is_windows_temp_vtb_path(&name) {
            let _ = std::fs::remove_file(&name);
        }
    }
    #[cfg(not(any(unix, windows)))]
    let _ = entries;
}

/// Unlink every active owned shared-memory segment without allocating or acquiring locks.
pub fn cleanup_all() {
    #[cfg(unix)]
    {
        for slot in &OWNED_SEGMENTS {
            if slot
                .state
                .compare_exchange(
                    SLOT_ACTIVE,
                    SLOT_UNLINKING,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                let cur_len =
                    (slot.len.load(Ordering::Relaxed) as usize).min(MAX_SEGMENT_NAME_BYTES - 1);
                let mut local = [0u8; MAX_SEGMENT_NAME_BYTES];
                // SAFETY: `SLOT_UNLINKING` prevents writers from modifying `slot.bytes`.
                unsafe {
                    let src = core::slice::from_raw_parts(slot.bytes.get().cast::<u8>(), cur_len);
                    local[..cur_len].copy_from_slice(src);
                }
                local[cur_len] = 0;
                if cur_len > 0 {
                    let ptr = local.as_ptr().cast::<libc::c_char>();
                    if local[..cur_len].starts_with(b"/tmp/vtb-") {
                        // SAFETY: `local` is stack-allocated and NUL-terminated.
                        unsafe {
                            let _ = libc::unlink(ptr);
                        }
                    } else {
                        // SAFETY: `local` is stack-allocated and NUL-terminated.
                        unsafe {
                            let _ = libc::shm_unlink(ptr);
                        }
                    }
                }
                slot.len.store(0, Ordering::Relaxed);
                slot.state.store(SLOT_EMPTY, Ordering::Release);
            }
        }
    }
    #[cfg(windows)]
    {
        for slot in &OWNED_SEGMENTS {
            if slot
                .state
                .compare_exchange(
                    SLOT_ACTIVE,
                    SLOT_UNLINKING,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                let cur_len =
                    (slot.len.load(Ordering::Relaxed) as usize).min(MAX_SEGMENT_NAME_BYTES - 1);
                let mut local = [0u8; MAX_SEGMENT_NAME_BYTES];
                // SAFETY: `SLOT_UNLINKING` prevents writers from modifying `slot.bytes`.
                unsafe {
                    let src = core::slice::from_raw_parts(slot.bytes.get().cast::<u8>(), cur_len);
                    local[..cur_len].copy_from_slice(src);
                }
                if cur_len > 0
                    && let Ok(path_str) = core::str::from_utf8(&local[..cur_len])
                    && is_windows_temp_vtb_path(path_str)
                {
                    let _ = std::fs::remove_file(path_str);
                }
                slot.len.store(0, Ordering::Relaxed);
                slot.state.store(SLOT_EMPTY, Ordering::Release);
            }
        }
    }
}

#[cfg(unix)]
mod signal_hook {
    use core::mem::MaybeUninit;
    use core::sync::atomic::{AtomicBool, Ordering};

    static INSTALLED: AtomicBool = AtomicBool::new(false);
    static DEFERRED: AtomicBool = AtomicBool::new(false);
    static mut PREV_SIGINT: MaybeUninit<libc::sigaction> = MaybeUninit::uninit();
    static mut PREV_SIGTERM: MaybeUninit<libc::sigaction> = MaybeUninit::uninit();

    extern "C" fn handle_termination_signal(
        sig: libc::c_int,
        info: *mut libc::siginfo_t,
        ucontext: *mut libc::c_void,
    ) {
        if DEFERRED.load(Ordering::Acquire) {
            return;
        }
        super::cleanup_all();

        let prev = match sig {
            // SAFETY: `PREV_SIGINT` is populated by `libc::sigaction` before `install()` registers
            // this handler and is never mutated afterward while `INSTALLED` remains true.
            libc::SIGINT => unsafe { (*core::ptr::addr_of!(PREV_SIGINT)).assume_init() },
            // SAFETY: `PREV_SIGTERM` is populated by `libc::sigaction` before `install()` registers
            // this handler and is never mutated afterward while `INSTALLED` remains true.
            libc::SIGTERM => unsafe { (*core::ptr::addr_of!(PREV_SIGTERM)).assume_init() },
            _ => {
                // SAFETY: `libc::_exit` is async-signal-safe and avoids running non-signal-safe
                // Rust destructors or stdio flushes inside a signal context.
                unsafe { libc::_exit(128 + sig) };
            }
        };

        let handler_addr = prev.sa_sigaction;
        if (prev.sa_flags & libc::SA_SIGINFO) != 0 && handler_addr != 0 {
            // SAFETY: `SA_SIGINFO` is set and `handler_addr` is non-null, so `sa_sigaction`
            // holds a valid C `extern "C" fn(c_int, *mut siginfo_t, *mut c_void)` handler.
            let sigaction_fn: extern "C" fn(libc::c_int, *mut libc::siginfo_t, *mut libc::c_void) =
                unsafe { core::mem::transmute(handler_addr) };
            sigaction_fn(sig, info, ucontext);
            return;
        }

        if handler_addr != libc::SIG_DFL && handler_addr != libc::SIG_IGN {
            // SAFETY: `SA_SIGINFO` is unset and `handler_addr` is neither `SIG_DFL` nor `SIG_IGN`,
            // so `sa_sigaction` holds a valid C `extern "C" fn(c_int)` handler.
            let handler_fn: extern "C" fn(libc::c_int) =
                unsafe { core::mem::transmute(handler_addr) };
            handler_fn(sig);
            return;
        }

        if handler_addr == libc::SIG_DFL {
            // SAFETY: `libc::sigaction` is POD valid when zeroed; `sigemptyset`, `sigaction`, and
            // `raise` are async-signal-safe POSIX functions used to re-raise with `SIG_DFL`.
            unsafe {
                let mut dfl: libc::sigaction = core::mem::zeroed();
                dfl.sa_sigaction = libc::SIG_DFL;
                libc::sigemptyset(&mut dfl.sa_mask);
                libc::sigaction(sig, &dfl, core::ptr::null_mut());
                libc::raise(sig);
            }
        }
    }

    pub fn install() -> std::io::Result<()> {
        if INSTALLED
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }

        // SAFETY: `INSTALLED` serializes one-time installation; `action` is zero-initialized and
        // its mask is cleared with `sigemptyset` before `libc::sigaction` writes `PREV_SIGINT` and
        // `PREV_SIGTERM` (`MaybeUninit<libc::sigaction>`) and activates `handle_termination_signal`.
        unsafe {
            let mut action: libc::sigaction = core::mem::zeroed();
            action.sa_sigaction = handle_termination_signal as *const () as usize;
            action.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
            libc::sigemptyset(&mut action.sa_mask);

            if libc::sigaction(
                libc::SIGINT,
                &action,
                core::ptr::addr_of_mut!(PREV_SIGINT).cast(),
            ) != 0
            {
                INSTALLED.store(false, Ordering::Release);
                return Err(std::io::Error::last_os_error());
            }
            if libc::sigaction(
                libc::SIGTERM,
                &action,
                core::ptr::addr_of_mut!(PREV_SIGTERM).cast(),
            ) != 0
            {
                INSTALLED.store(false, Ordering::Release);
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(())
    }

    pub fn defer() {
        DEFERRED.store(true, Ordering::Release);
    }
}

/// Install async-signal-safe `SIGINT` and `SIGTERM` handlers that invoke [`cleanup_all`].
pub fn install_signal_cleanup() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        signal_hook::install()
    }
    #[cfg(not(unix))]
    {
        Ok(())
    }
}

/// Hand `SIGINT` and `SIGTERM` to a graceful shutdown that drops owned segments itself.
///
/// Call this once a handler registered after [`install_signal_cleanup`] owns shutdown, such as
/// Tokio signal streams, which chain to the earlier handler. From then on the cleanup handler
/// returns without unlinking segments or re-raising the signal, so the process keeps running
/// until the graceful shutdown finishes.
pub fn defer_signal_cleanup() {
    #[cfg(unix)]
    signal_hook::defer();
}

/// Reap shared-memory segments matching `prefixes` whose owner PID is dead.
///
/// Scans `/dev/shm` when present (Linux) and otherwise probes `prefixes` directly as POSIX
/// segment names (for example macOS XNU, where `shm_open` is kernel-backed without `/dev/shm`).
/// Segments without a valid [`crate::shm::ShmOwnerHeader`] or owned by a live PID are preserved.
pub fn reap_dead_owner_segments(prefixes: &[&str]) -> u32 {
    #[cfg(unix)]
    {
        let shm_dir = std::path::Path::new("/dev/shm");
        if !shm_dir.exists() {
            return reap_named_candidates(prefixes);
        }
        let Ok(entries) = std::fs::read_dir(shm_dir) else {
            return reap_named_candidates(prefixes);
        };

        let mut reaped = 0u32;
        for entry in entries.flatten() {
            let Some(file_name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let matches_prefix = prefixes.iter().any(|prefix| {
                let bare = prefix.strip_prefix('/').unwrap_or(prefix);
                !bare.is_empty() && file_name.starts_with(bare)
            });
            if !matches_prefix {
                continue;
            }
            let posix_name = format!("/{file_name}");
            if crate::shm::try_unlink_if_dead_owner(&posix_name) {
                reaped += 1;
            }
        }
        reaped
    }
    #[cfg(not(unix))]
    {
        let _ = prefixes;
        0
    }
}

#[cfg(unix)]
fn reap_named_candidates(prefixes: &[&str]) -> u32 {
    let mut seen: Vec<String> = Vec::new();
    let mut reaped = 0u32;
    for prefix in prefixes {
        let bare = prefix.strip_prefix('/').unwrap_or(prefix);
        if bare.is_empty() {
            continue;
        }
        let posix_name = format!("/{bare}");
        if seen.iter().any(|existing| existing == &posix_name) {
            continue;
        }
        seen.push(posix_name.clone());
        if crate::shm::try_unlink_if_dead_owner(&posix_name) {
            reaped += 1;
        }
    }
    reaped
}

#[cfg(test)]
mod tests {
    use super::*;

    static TEST_TRACKING_LOCK: Mutex<()> = Mutex::new(());

    struct LimitGuard(usize);

    impl Drop for LimitGuard {
        fn drop(&mut self) {
            let _ = set_max_tracked_segments(self.0);
        }
    }

    #[test]
    fn registration_handles_overflow_without_panicking() {
        let _lock = TEST_TRACKING_LOCK.lock().unwrap();
        let mut names = Vec::new();
        for idx in 0..(MAX_OWNED_SEGMENTS + 8) {
            let name = crate::shm::unique_test_shm_name(&format!("/vtb-reg-cap-{idx}"));
            register_owned(&name);
            names.push(name);
        }
        for name in &names {
            unregister_owned(name);
        }
    }

    #[cfg(test)]
    fn is_tracked(name: &str) -> bool {
        let raw = name.as_bytes();
        for slot in &OWNED_SEGMENTS {
            if slot
                .state
                .compare_exchange(
                    SLOT_ACTIVE,
                    SLOT_WRITING,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                let cur_len = slot.len.load(Ordering::Relaxed) as usize;
                // SAFETY: Holding `SLOT_WRITING` gives exclusive access to `slot.bytes`.
                let same = cur_len == raw.len()
                    && unsafe {
                        core::slice::from_raw_parts(slot.bytes.get().cast::<u8>(), cur_len) == raw
                    };
                slot.state.store(SLOT_ACTIVE, Ordering::Release);
                if same {
                    return true;
                }
            }
        }
        OVERFLOW_OWNED_SEGMENTS
            .lock()
            .is_ok_and(|overflow| overflow.iter().any(|entry| entry == name))
    }

    #[test]
    fn set_max_tracked_segments_validates_and_enforces_custom_bounds() {
        if std::env::var("VTB_TRACKED_BOUNDS_CHILD").as_deref() != Ok("1") {
            let exe = std::env::current_exe().expect("current_exe");
            let status = std::process::Command::new(&exe)
                .env("VTB_TRACKED_BOUNDS_CHILD", "1")
                .arg("--exact")
                .arg(
                    "cleanup::tests::set_max_tracked_segments_validates_and_enforces_custom_bounds",
                )
                .status()
                .expect("spawn tracked bounds child");
            assert!(status.success());
            return;
        }
        let _lock = TEST_TRACKING_LOCK.lock().unwrap();
        let _restore = LimitGuard(max_tracked_segments());

        assert_eq!(max_tracked_segments(), MAX_OWNED_SEGMENTS);
        assert_eq!(
            set_max_tracked_segments(0),
            Err(MAX_CONFIGURABLE_TRACKED_SEGMENTS)
        );
        assert_eq!(
            set_max_tracked_segments(MAX_CONFIGURABLE_TRACKED_SEGMENTS + 1),
            Err(MAX_CONFIGURABLE_TRACKED_SEGMENTS)
        );
        assert_eq!(max_tracked_segments(), MAX_OWNED_SEGMENTS);

        let low_limit = tracked_segment_count() + 4;
        assert!(low_limit < MAX_OWNED_SEGMENTS);
        assert_eq!(set_max_tracked_segments(low_limit), Ok(()));
        assert_eq!(max_tracked_segments(), low_limit);

        let mut low_names = Vec::new();
        for idx in 0..16 {
            let name = crate::shm::unique_test_shm_name(&format!("/vtb-low-cap-{idx}"));
            register_owned(&name);
            low_names.push(name);
        }
        assert!(is_tracked(&low_names[0]));
        assert!(!is_tracked(&low_names[15]));
        let low_tracked_count = low_names.iter().filter(|name| is_tracked(name)).count();
        assert!((1..=low_limit).contains(&low_tracked_count));
        for name in &low_names {
            unregister_owned(name);
            assert!(!is_tracked(name));
        }

        let high_limit = MAX_OWNED_SEGMENTS + 32;
        assert_eq!(set_max_tracked_segments(high_limit), Ok(()));
        assert_eq!(max_tracked_segments(), high_limit);

        let mut high_names = Vec::new();
        for idx in 0..(high_limit + 64) {
            let name = crate::shm::unique_test_shm_name(&format!("/vtb-hi-cap-{idx}"));
            register_owned(&name);
            high_names.push(name);
        }
        assert!(is_tracked(&high_names[0]));
        assert!(!is_tracked(&high_names[high_names.len() - 1]));
        assert!(OVERFLOW_COUNT.load(Ordering::Acquire) > 0);

        let overflow_snapshot: Vec<String> = OVERFLOW_OWNED_SEGMENTS
            .lock()
            .unwrap()
            .iter()
            .filter(|name| name.contains("vtb-hi-cap-"))
            .cloned()
            .collect();
        assert!(overflow_snapshot.len() >= 2);
        let overflow_name = &overflow_snapshot[0];
        assert!(is_tracked(overflow_name));
        unregister_owned(overflow_name);
        assert!(!is_tracked(overflow_name));

        cleanup_overflow();
        for name in &overflow_snapshot[1..] {
            assert!(!is_tracked(name));
        }
        for name in &high_names {
            unregister_owned(name);
            assert!(!is_tracked(name));
        }
    }

    #[cfg(unix)]
    #[test]
    fn reap_named_candidates_unlinks_dead_owner_and_preserves_live_owner() {
        if std::env::var("VTB_REAP_DIRLESS_CHILD").as_deref() == Ok("1") {
            let child_name = std::env::var("VTB_REAP_DIRLESS_NAME").expect("child shm name");
            let seg = crate::shm::ShmRegion::create_named(&child_name, 4096).expect("create child");
            std::mem::forget(seg);
            return;
        }

        let dead_name = crate::shm::unique_test_shm_name("/vtb-rd");
        let live_name = crate::shm::unique_test_shm_name("/vtb-rl");
        let live_seg = match crate::shm::ShmRegion::create_named(&live_name, 4096) {
            Ok(seg) => seg,
            Err(crate::shm::ShmError::Sys(err))
                if err.kind() == std::io::ErrorKind::PermissionDenied =>
            {
                return;
            }
            Err(err) => panic!("{err:?}"),
        };

        let exe = std::env::current_exe().expect("current_exe");
        let status = std::process::Command::new(&exe)
            .env("VTB_REAP_DIRLESS_CHILD", "1")
            .env("VTB_REAP_DIRLESS_NAME", &dead_name)
            .arg("--exact")
            .arg(
                "cleanup::tests::reap_named_candidates_unlinks_dead_owner_and_preserves_live_owner",
            )
            .status()
            .expect("spawn dead owner child");
        assert!(status.success());

        let bare_dead = dead_name.trim_start_matches('/');
        let reaped = reap_named_candidates(&[&dead_name, bare_dead, &live_name, ""]);
        assert_eq!(reaped, 1);
        assert!(crate::shm::ShmRegion::open_named(&dead_name, 4096).is_err());
        assert!(crate::shm::ShmRegion::open_named(&live_name, 4096).is_ok());
        drop(live_seg);
    }

    #[cfg(unix)]
    #[test]
    fn cleanup_overflow_unlinks_registered_overflow_segments_idempotently() {
        if std::env::var("VTB_CLEANUP_OVF_CHILD").as_deref() != Ok("1") {
            let exe = std::env::current_exe().expect("current_exe");
            let status = std::process::Command::new(&exe)
                .env("VTB_CLEANUP_OVF_CHILD", "1")
                .arg("--exact")
                .arg("cleanup::tests::cleanup_overflow_unlinks_registered_overflow_segments_idempotently")
                .status()
                .expect("spawn cleanup overflow child");
            assert!(status.success());
            return;
        }
        let _lock = TEST_TRACKING_LOCK.lock().unwrap();
        let _restore = LimitGuard(max_tracked_segments());

        set_max_tracked_segments(MAX_OWNED_SEGMENTS + 8).expect("set limit");
        let mut fixed_names = Vec::new();
        for idx in 0..MAX_OWNED_SEGMENTS {
            let name = crate::shm::unique_test_shm_name(&format!("/vtb-ovf-fill-{idx}"));
            register_owned(&name);
            fixed_names.push(name);
        }

        let ovf_path = format!(
            "/tmp/vtb-ovf-cleanup-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let region = crate::shm::ShmRegion::create_file_backed(&ovf_path, 4096)
            .expect("create_file_backed overflow");
        std::mem::forget(region);

        assert!(std::path::Path::new(&ovf_path).exists());
        assert!(is_tracked(&ovf_path));
        assert!(OVERFLOW_COUNT.load(Ordering::Acquire) >= 1);

        cleanup_overflow();
        assert!(!std::path::Path::new(&ovf_path).exists());
        assert!(!is_tracked(&ovf_path));
        assert_eq!(OVERFLOW_COUNT.load(Ordering::Acquire), 0);

        cleanup_overflow();
        assert_eq!(OVERFLOW_COUNT.load(Ordering::Acquire), 0);

        for name in &fixed_names {
            unregister_owned(name);
        }
    }
}
