//! Shared memory region abstraction.

#[cfg(test)]
mod tests;
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

use core::ptr::NonNull;
use std::cell::Cell;
use std::ffi::{NulError, c_void};
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, Ordering};

#[cfg(unix)]
use std::ffi::CString;
#[cfg(unix)]
use std::os::fd::RawFd;
#[cfg(windows)]
use std::os::windows::io::RawHandle;

#[cfg(unix)]
pub(crate) use unix::{is_pid_alive, try_unlink_if_dead_owner};
#[cfg(unix)]
pub use unix::{probe_owner_pid, shm_unlink_named};
#[cfg(windows)]
pub(crate) use windows::is_pid_alive;
#[cfg(windows)]
pub use windows::{
    WinReadOnlyView, is_windows_temp_vtb_path, probe_owner_pid, shm_unlink_named, win_close_handle,
    win_duplicate_handle,
};

#[cfg(not(windows))]
/// Return `true` when `name` refers to a `vtb-*` file directly inside the OS temporary directory.
pub fn is_windows_temp_vtb_path(_name: &str) -> bool {
    false
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn is_pid_alive(_pid: u32) -> bool {
    false
}

#[cfg(unix)]
const INVALID_HANDLE: RawFd = -1;
#[cfg(windows)]
const INVALID_HANDLE: RawHandle = std::ptr::null_mut();

#[cfg(unix)]
pub type ShmHandle = RawFd;
#[cfg(windows)]
pub type ShmHandle = RawHandle;

/// Shared-memory ownership header state indicating creator initialization is in progress.
pub const SHM_INIT_PENDING: u32 = 0;
/// Shared-memory ownership header state indicating the region is ready for attachers.
pub const SHM_INIT_READY: u32 = 1;
#[cfg(any(unix, windows))]
const SHM_INIT_REAPING: u32 = 2;

const SHM_OWNER_MAGIC: u64 = u64::from_le_bytes(*b"VTBOWNR1");
#[cfg(any(unix, windows))]
const INIT_WAIT_TIMEOUT_MS: u64 = 2000;

/// Maximum POSIX shared-memory name length in bytes, including the leading `/`.
///
/// macOS XNU caps names at `PSHMNAMLEN` (31 bytes); other Unix hosts accept `NAME_MAX` (255 bytes).
#[cfg(target_os = "macos")]
pub const SHM_NAME_MAX_LEN: usize = 31;
/// Maximum POSIX shared-memory name length in bytes, including the leading `/`.
///
/// macOS XNU caps names at `PSHMNAMLEN` (31 bytes); other Unix hosts accept `NAME_MAX` (255 bytes).
#[cfg(not(target_os = "macos"))]
pub const SHM_NAME_MAX_LEN: usize = 255;

/// Metadata stored in the ownership trailer page of a named shared-memory segment.
#[repr(C)]
#[derive(Debug)]
pub struct ShmOwnerHeader {
    pub init_state: AtomicU32,
    pub owner_pid: AtomicU32,
    pub owner_generation: AtomicU64,
}

#[repr(C)]
struct ShmOwnerPage {
    header: ShmOwnerHeader,
    magic: AtomicU64,
    user_len: AtomicU64,
    active_peers: AtomicU32,
}

const _: () = assert!(
    core::mem::size_of::<ShmOwnerPage>() <= 4096 && core::mem::align_of::<ShmOwnerPage>() <= 4096
);

/// Opt-in Unix peer authentication policy for local UDS broker attachment and named SHM.
///
/// Defaults to [`PeerAuthPolicy::SameUid`], preserving strict single-user (`0o700`/`0o600`)
/// ownership. On Windows, only [`PeerAuthPolicy::SameUid`] (current-user-SID Named Pipes) is
/// supported; Unix-only [`PeerAuthPolicy::AllowGid`] and [`PeerAuthPolicy::AllowUids`] fail
/// closed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum PeerAuthPolicy {
    /// Strict same-UID ownership (`0o700` parent directory, `0o600` socket and SHM).
    #[default]
    SameUid,
    /// Allow peers whose primary effective GID (`egid` reported by `SO_PEERCRED`/`getpeereid`;
    /// supplementary groups are not queried) matches the configured group ID (`0o750` parent
    /// directory, `0o660` socket and SHM).
    AllowGid(u32),
    /// Allow peers whose effective UID appears in the non-empty allowlist, verified via kernel
    /// `SO_PEERCRED`/`getpeereid` before secret verification.
    AllowUids(Vec<u32>),
}

/// Backing storage kind selected by [`ShmRegion::create_anonymous_or_spill`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShmBackingKind {
    /// Linux sealed anonymous `memfd_create` descriptor.
    Memfd,
    /// Immediately unlinked POSIX `shm_open` descriptor (`<= 30`-byte name).
    PosixShm,
    /// Immediately unlinked file-backed `mmap` spill descriptor under `/tmp` (or `$TMPDIR`).
    SpillFile,
    /// Windows anonymous pagefile-backed section handle.
    WindowsSection,
}

/// Outcome of [`ShmRegion::open_or_create_named`].
#[derive(Debug)]
pub enum NamedAttach {
    Created(ShmRegion),
    Attached(ShmRegion),
}

#[derive(Debug, thiserror::Error)]
pub enum ShmError {
    #[error("invalid shared memory size")]
    InvalidSize,
    #[error("invalid shared memory name")]
    InvalidName,
    #[error("shared memory region is already owned by live pid {owner_pid}")]
    InUse { owner_pid: u32 },
    #[error("timed out waiting for shared memory initialization")]
    InitTimeout,
    #[error("unsupported shared memory peer auth policy: {0}")]
    UnsupportedPolicy(&'static str),
    #[error("system call failed: {0}")]
    Sys(#[from] io::Error),
    #[error("invalid shared memory name: {0}")]
    Name(#[from] NulError),
    #[error("shared memory mapping failed")]
    MapFailed,
}

impl ShmError {
    /// Return `true` when shared-memory creation or mapping failed due to OS
    /// permission or sandbox restrictions (`EPERM`, `EACCES`, `EROFS`, or
    /// `ENOSYS` on Unix; `ERROR_ACCESS_DENIED` on Windows).
    #[must_use]
    pub fn is_permission_error(&self) -> bool {
        let Self::Sys(io_err) = self else {
            return false;
        };
        if matches!(
            io_err.kind(),
            io::ErrorKind::PermissionDenied
                | io::ErrorKind::ReadOnlyFilesystem
                | io::ErrorKind::Unsupported
        ) {
            return true;
        }
        #[cfg(unix)]
        {
            matches!(
                io_err.raw_os_error(),
                Some(libc::EPERM | libc::EACCES | libc::EROFS | libc::ENOSYS)
            )
        }
        #[cfg(windows)]
        {
            matches!(
                io_err.raw_os_error(),
                Some(code) if code == windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED as i32
            )
        }
        #[cfg(not(any(unix, windows)))]
        {
            false
        }
    }
}

thread_local! {
    static FORCE_OVERFLOW_EPERM_TLS: Cell<bool> = const { Cell::new(false) };
}

/// Enable or disable simulated permission errors (`EPERM` / `ERROR_ACCESS_DENIED`) in
/// [`ShmRegion::create_overflow_region`] on the current thread, returning the previous setting.
#[doc(hidden)]
pub fn set_force_overflow_eperm(enabled: bool) -> bool {
    FORCE_OVERFLOW_EPERM_TLS.with(|flag| flag.replace(enabled))
}

#[cfg(any(unix, windows))]
pub(crate) fn is_force_overflow_eperm() -> bool {
    FORCE_OVERFLOW_EPERM_TLS.with(Cell::get)
        || std::env::var_os("VERTEBRA_SHM_FORCE_EPERM")
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// Represents a mapped shared memory region.
#[derive(Debug)]
pub struct ShmRegion {
    ptr: NonNull<u8>,
    len: usize,
    map_ptr: NonNull<u8>,
    #[cfg_attr(
        not(unix),
        allow(dead_code, reason = "map_len is only passed to munmap on Unix targets")
    )]
    map_len: usize,
    owner_header_offset: Option<usize>,
    is_named: bool,
    unlink_disarmed: AtomicBool,
    #[cfg(unix)]
    handle: ShmHandle,
    #[cfg(unix)]
    owns_handle: bool,
    #[cfg(windows)]
    handle: AtomicPtr<c_void>,
    #[cfg(windows)]
    owns_handle: AtomicBool,
    owns_mapping: bool,
    #[cfg(windows)]
    counted_peer: bool,
    #[cfg(unix)]
    unlink_name: Mutex<Option<CString>>,
    #[cfg(windows)]
    unlink_state: Mutex<Option<windows::WindowsUnlinkTarget>>,
}

// SAFETY: `ShmRegion` owns an OS virtual-memory mapping (`mmap`/`MapViewOfFile`) that can be
// safely transferred and shared across threads when callers synchronize interior writes.
unsafe impl Send for ShmRegion {}
// SAFETY: `ShmRegion` exposes mutable access only through `unsafe fn as_mut_slice` and guards
// interior unlink/handle state behind `Mutex` and atomics, so concurrent shared references cannot cause data races.
unsafe impl Sync for ShmRegion {}

/// C-ABI shared-memory ownership capsule for zero-copy cross-extension handoff (`vertebra.ShmCapsule.v2`).
#[repr(C)]
#[derive(Debug)]
pub struct ShmCapsule {
    pub ptr: *mut u8,
    pub len: usize,
    pub ctx: AtomicPtr<c_void>,
    pub drop_fn: unsafe extern "C" fn(*mut c_void),
    pub unlink_fn: Option<unsafe extern "C" fn(*mut c_void) -> bool>,
    pub disarm_unlink_fn: Option<unsafe extern "C" fn(*mut c_void) -> u8>,
    pub rearm_unlink_fn: Option<unsafe extern "C" fn(*mut c_void) -> u8>,
    pub is_named: u8,
}

// SAFETY: `ShmCapsule` transfers ownership of a thread-safe `Arc<ShmRegion>` mapping (`Send + Sync`).
unsafe impl Send for ShmCapsule {}
// SAFETY: `ShmCapsule` synchronizes ownership claims via `AtomicPtr` (`ctx`) without unsynchronized interior mutation.
unsafe impl Sync for ShmCapsule {}

// SAFETY: C-ABI destructor callback invoked at most once with the raw `Arc<ShmRegion>` pointer
// previously produced by `ShmCapsule::from_arc` (or null).
unsafe extern "C" fn drop_shm_region_arc(ctx: *mut c_void) {
    if !ctx.is_null() {
        // SAFETY: `ctx` was produced via `Arc::into_raw` on an `Arc<ShmRegion>` in
        // `ShmCapsule::from_arc` and ownership is surrendered at most once to `drop_fn`.
        unsafe {
            drop(Arc::from_raw(ctx.cast::<ShmRegion>()));
        }
    }
}

// SAFETY: C-ABI unlink callback invoked while the caller still owns a live `ctx` pointer
// produced by `ShmCapsule::from_arc` (or null).
unsafe extern "C" fn unlink_shm_region_arc(ctx: *mut c_void) -> bool {
    if ctx.is_null() {
        return false;
    }
    #[cfg(any(unix, windows))]
    {
        // SAFETY: `ctx` points to a live `ShmRegion` inside an `Arc<ShmRegion>` whose strong
        // count remains non-zero while the caller holds ownership of `ctx`.
        let region = unsafe { &*(ctx as *const ShmRegion) };
        region.unlink_now()
    }
    #[cfg(not(any(unix, windows)))]
    {
        false
    }
}

// SAFETY: C-ABI disarm-unlink callback invoked while the caller still owns a live `ctx`
// pointer produced by `ShmCapsule::from_arc` (or null). Returns `1` if an armed target
// transitioned to disarmed, `0` otherwise.
unsafe extern "C" fn disarm_unlink_shm_region_arc(ctx: *mut c_void) -> u8 {
    if ctx.is_null() {
        return 0;
    }
    #[cfg(any(unix, windows))]
    {
        // SAFETY: `ctx` points to a live `ShmRegion` inside an `Arc<ShmRegion>` whose strong
        // count remains non-zero while the caller holds ownership of `ctx`.
        let region = unsafe { &*(ctx as *const ShmRegion) };
        u8::from(region.disarm_unlink())
    }
    #[cfg(not(any(unix, windows)))]
    {
        0
    }
}

// SAFETY: C-ABI rearm-unlink callback invoked while the caller still owns a live `ctx`
// pointer produced by `ShmCapsule::from_arc` (or null). Returns `1` if a disarmed target
// transitioned back to armed, `0` otherwise.
unsafe extern "C" fn rearm_unlink_shm_region_arc(ctx: *mut c_void) -> u8 {
    if ctx.is_null() {
        return 0;
    }
    #[cfg(any(unix, windows))]
    {
        // SAFETY: `ctx` points to a live `ShmRegion` inside an `Arc<ShmRegion>` whose strong
        // count remains non-zero while the caller holds ownership of `ctx`.
        let region = unsafe { &*(ctx as *const ShmRegion) };
        u8::from(region.rearm_unlink())
    }
    #[cfg(not(any(unix, windows)))]
    {
        0
    }
}

impl ShmCapsule {
    /// Wrap an [`Arc<ShmRegion>`] into a C-ABI [`ShmCapsule`] whose `drop_fn` releases the `Arc`,
    /// whose `unlink_fn` invokes [`ShmRegion::unlink_now`] once, and whose `disarm_unlink_fn` /
    /// `rearm_unlink_fn` invoke [`ShmRegion::disarm_unlink`] and [`ShmRegion::rearm_unlink`].
    pub fn from_arc(region: Arc<ShmRegion>) -> Self {
        let ptr = region.as_ptr();
        let len = region.len();
        let is_named = u8::from(region.is_named());
        let ctx = AtomicPtr::new(Arc::into_raw(region) as *mut c_void);
        Self {
            ptr,
            len,
            ctx,
            drop_fn: drop_shm_region_arc,
            unlink_fn: Some(unlink_shm_region_arc),
            disarm_unlink_fn: Some(disarm_unlink_shm_region_arc),
            rearm_unlink_fn: Some(rearm_unlink_shm_region_arc),
            is_named,
        }
    }
}

impl ShmRegion {
    /// Create a new shared memory region and map it into the current process.
    pub fn create(size: usize) -> Result<Self, ShmError> {
        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        let size = align_to_page(size)?;
        #[cfg(target_os = "linux")]
        {
            if let Ok(region) = unix::create_memfd_region(size) {
                return Ok(region);
            }
        }
        #[cfg(unix)]
        {
            return unix::create_shm_open_region(size);
        }
        #[cfg(windows)]
        {
            return windows::create_windows_region(size);
        }
        #[allow(
            unreachable_code,
            reason = "fallback return for targets that are neither unix nor windows"
        )]
        Err(ShmError::InvalidSize)
    }

    /// Create an anonymous, `SCM_RIGHTS`-transferable shared-memory region, spilling to an
    /// immediately unlinked file-backed `mmap` when `/dev/shm` headroom is constrained.
    ///
    /// On Linux, prefers sealed `memfd_create` (`ShmBackingKind::Memfd`) and falls back to
    /// unlinked `<= 30`-byte `shm_open` (`ShmBackingKind::PosixShm`) when
    /// `dev_shm_has_headroom(size + headroom_margin)` succeeds and `VERTEBRA_OVERFLOW_BACKEND` is
    /// not `"tmp"`. When headroom is insufficient (or SHM creation fails with `ENOSPC`, `ENOMEM`,
    /// or a permission error), creates and immediately unlinks a `/tmp/vtb-slab-*` spill file
    /// (`ShmBackingKind::SpillFile`) with `unlink_name = None` so `Drop` never re-unlinks the path.
    /// On Windows, allocates an anonymous pagefile-backed section (`ShmBackingKind::WindowsSection`).
    pub fn create_anonymous_or_spill(
        size: usize,
        headroom_margin: usize,
    ) -> Result<(Self, ShmBackingKind), ShmError> {
        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        let aligned = align_to_page(size)?;
        #[cfg(unix)]
        {
            let prefer_tmp = std::env::var("VERTEBRA_OVERFLOW_BACKEND")
                .ok()
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("tmp"));
            let has_headroom =
                !prefer_tmp && dev_shm_has_headroom(aligned.saturating_add(headroom_margin));
            return unix::create_anonymous_or_spill_with_headroom(aligned, has_headroom);
        }
        #[cfg(windows)]
        {
            let _ = headroom_margin;
            return windows::create_windows_region(aligned)
                .map(|region| (region, ShmBackingKind::WindowsSection));
        }
        #[allow(
            unreachable_code,
            reason = "fallback return for targets that are neither unix nor windows"
        )]
        Err(ShmError::InvalidSize)
    }

    /// Create an anonymous or spilled shared-memory region using an explicit `has_headroom` probe
    /// result so callers and tests can deterministically exercise both SHM and spill paths.
    pub fn create_anonymous_or_spill_with_headroom(
        size: usize,
        has_headroom: bool,
    ) -> Result<(Self, ShmBackingKind), ShmError> {
        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        let aligned = align_to_page(size)?;
        #[cfg(unix)]
        {
            return unix::create_anonymous_or_spill_with_headroom(aligned, has_headroom);
        }
        #[cfg(windows)]
        {
            let _ = has_headroom;
            return windows::create_windows_region(aligned)
                .map(|region| (region, ShmBackingKind::WindowsSection));
        }
        #[allow(
            unreachable_code,
            reason = "fallback return for targets that are neither unix nor windows"
        )]
        Err(ShmError::InvalidSize)
    }

    /// Create an anonymous memory region mapped into the current process without
    /// touching `/dev/shm` or POSIX `shm_open`.
    ///
    /// On Unix this allocates page-aligned anonymous memory via `MAP_SHARED | MAP_ANONYMOUS`
    /// so writes and atomics remain shared across `fork()`, without allocating a file descriptor
    /// or named-segment ownership trailer.
    /// On Windows it delegates to `create_windows_region` (anonymous pagefile-backed section).
    pub fn create_in_process(size: usize) -> Result<Self, ShmError> {
        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        let size = align_to_page(size)?;
        #[cfg(unix)]
        {
            // SAFETY: Anonymous shared mapping takes `fd = -1` and `offset = 0`; the result is
            // checked against `MAP_FAILED` and `NonNull::new` before constructing `ShmRegion`.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    size,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                )
            };
            if ptr == libc::MAP_FAILED {
                return Err(io::Error::last_os_error().into());
            }
            let nn_ptr = NonNull::new(ptr.cast::<u8>()).ok_or(ShmError::MapFailed)?;
            return Ok(Self {
                ptr: nn_ptr,
                len: size,
                map_ptr: nn_ptr,
                map_len: size,
                owner_header_offset: None,
                is_named: false,
                unlink_disarmed: AtomicBool::new(false),
                handle: INVALID_HANDLE,
                owns_handle: false,
                owns_mapping: true,
                unlink_name: Mutex::new(None),
            });
        }
        #[cfg(windows)]
        {
            return windows::create_windows_region(size);
        }
        #[allow(
            unreachable_code,
            reason = "fallback return for targets that are neither unix nor windows"
        )]
        Err(ShmError::InvalidSize)
    }

    /// Map an existing shared memory handle into this process.
    ///
    /// # Safety
    /// The caller must ensure the handle is valid and sized for `size` bytes.
    pub unsafe fn map(handle: ShmHandle, size: usize) -> Result<Self, ShmError> {
        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        let size = align_to_page(size)?;
        #[cfg(unix)]
        {
            // SAFETY: Caller guarantees `handle` is a valid open FD sized for `size` page-aligned bytes.
            return unsafe { unix::map_fd_region(handle, size) };
        }
        #[cfg(windows)]
        {
            // SAFETY: Caller guarantees `handle` is a valid mapping handle sized for `size` page-aligned bytes.
            return unsafe { windows::map_windows_region(handle, size) };
        }
        #[allow(
            unreachable_code,
            reason = "fallback return for targets that are neither unix nor windows"
        )]
        Err(ShmError::InvalidSize)
    }

    /// Map an existing shared memory file descriptor / handle into this process.
    #[cfg_attr(
        windows,
        allow(
            clippy::not_unsafe_ptr_arg_deref,
            reason = "ShmHandle is RawHandle (*mut c_void) on Windows; callers pass a valid OS handle"
        )
    )]
    pub fn from_fd(handle: ShmHandle, size: usize) -> Result<Self, ShmError> {
        // SAFETY: Caller transfers an open `handle` backed by at least `size` bytes; `Self::map`
        // validates non-zero page-aligned size and returns any OS mapping error.
        unsafe { Self::map(handle, size) }
    }

    #[cfg(any(unix, windows))]
    fn mark_owner_ready(&self) {
        if let Some(off) = self.owner_header_offset {
            // SAFETY: `off` points to `ShmOwnerPage` within `self.map_ptr..self.map_ptr + self.map_len`.
            let owner_page = unsafe { &*(self.map_ptr.as_ptr().add(off) as *const ShmOwnerPage) };
            owner_page
                .header
                .init_state
                .store(SHM_INIT_READY, Ordering::Release);
        }
    }

    #[cfg(any(unix, windows))]
    fn reset_owner_on_init_failure(&self) {
        if let Some(off) = self.owner_header_offset {
            // SAFETY: `off` points to `ShmOwnerPage` within `self.map_ptr..self.map_ptr + self.map_len`.
            let owner_page = unsafe { &*(self.map_ptr.as_ptr().add(off) as *const ShmOwnerPage) };
            owner_page.header.owner_pid.store(0, Ordering::Release);
            owner_page
                .header
                .init_state
                .store(SHM_INIT_PENDING, Ordering::Release);
        }
    }

    /// Return the registered owner PID from the segment ownership trailer, if present.
    pub fn owner_pid(&self) -> Option<u32> {
        let off = self.owner_header_offset?;
        // SAFETY: `off` points to a validated `ShmOwnerPage` inside `self.map_ptr..self.map_ptr + self.map_len`.
        let owner_page = unsafe { &*(self.map_ptr.as_ptr().add(off) as *const ShmOwnerPage) };
        if owner_page.magic.load(Ordering::Acquire) != SHM_OWNER_MAGIC {
            return None;
        }
        let pid = owner_page.header.owner_pid.load(Ordering::Acquire);
        if pid == 0 { None } else { Some(pid) }
    }

    /// Return the owner generation counter stored in the ownership trailer, if present.
    pub fn owner_generation(&self) -> Option<u64> {
        let off = self.owner_header_offset?;
        // SAFETY: `off` points to a validated `ShmOwnerPage` inside `self.map_ptr..self.map_ptr + self.map_len`.
        let owner_page = unsafe { &*(self.map_ptr.as_ptr().add(off) as *const ShmOwnerPage) };
        if owner_page.magic.load(Ordering::Acquire) != SHM_OWNER_MAGIC {
            return None;
        }
        Some(owner_page.header.owner_generation.load(Ordering::Acquire))
    }

    /// Return `true` when the segment has a registered live owner process.
    pub fn owner_alive(&self) -> bool {
        self.owner_pid().is_some_and(is_pid_alive)
    }

    /// Get the raw bytes as an immutable slice.
    ///
    /// # Safety
    /// The caller must ensure no mutable aliasing occurs across processes.
    pub unsafe fn as_slice(&self) -> &[u8] {
        // SAFETY: `self.ptr` is a `NonNull` valid mapping of `self.len` bytes for `&self`'s
        // lifetime, and the caller guarantees no conflicting unsynchronized mutable aliasing.
        unsafe { core::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    /// Get the raw bytes as a mutable slice.
    ///
    /// # Safety
    /// The caller must ensure exclusive write access to this mapping.
    pub unsafe fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: `self.ptr` is a `NonNull` valid mapping of `self.len` bytes with exclusive
        // `&mut self` access, and the caller guarantees cross-process write exclusivity.
        unsafe { core::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }

    /// Create a ShmRegion from a raw pointer for tests.
    ///
    /// # Safety
    /// Caller must ensure `ptr` is valid for `len` bytes.
    pub unsafe fn from_raw(ptr: *mut u8, len: usize) -> Self {
        let ptr = NonNull::new(ptr).expect("ptr must be non-null");
        Self {
            ptr,
            len,
            map_ptr: ptr,
            map_len: len,
            owner_header_offset: None,
            is_named: false,
            unlink_disarmed: AtomicBool::new(false),
            #[cfg(unix)]
            handle: INVALID_HANDLE,
            #[cfg(unix)]
            owns_handle: false,
            #[cfg(windows)]
            handle: AtomicPtr::new(INVALID_HANDLE),
            #[cfg(windows)]
            owns_handle: AtomicBool::new(false),
            owns_mapping: false,
            #[cfg(windows)]
            counted_peer: false,
            #[cfg(unix)]
            unlink_name: Mutex::new(None),
            #[cfg(windows)]
            unlink_state: Mutex::new(None),
        }
    }

    /// Return `true` when this region is backed by a named SHM object or named overflow file
    /// that peer processes can open by name.
    #[inline]
    pub fn is_named(&self) -> bool {
        self.is_named
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    pub fn handle(&self) -> Option<ShmHandle> {
        #[cfg(unix)]
        {
            if self.handle == INVALID_HANDLE {
                None
            } else {
                Some(self.handle)
            }
        }
        #[cfg(windows)]
        {
            let handle = self.handle.load(Ordering::Acquire);
            if handle.is_null() { None } else { Some(handle) }
        }
        #[cfg(not(any(unix, windows)))]
        {
            None
        }
    }

    /// Return the OS-reported backing byte length for file/SHM-backed regions, if available.
    pub fn backing_len(&self) -> Option<usize> {
        #[cfg(unix)]
        {
            let fd = self.handle()?;
            // SAFETY: `libc::stat` is plain-old-data valid when zero-initialized, and `fd` is live.
            unsafe {
                let mut st: libc::stat = core::mem::zeroed();
                if libc::fstat(fd, &mut st) == 0 && st.st_size >= 0 {
                    return usize::try_from(st.st_size).ok();
                }
            }
        }
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Memory::{MEMORY_BASIC_INFORMATION, VirtualQuery};
            if !self.owns_mapping {
                return None;
            }
            // SAFETY: `MEMORY_BASIC_INFORMATION` is POD valid when zero-initialized and `self.map_ptr` is mapped.
            unsafe {
                let mut info: MEMORY_BASIC_INFORMATION = core::mem::zeroed();
                if VirtualQuery(
                    self.map_ptr.as_ptr().cast(),
                    &mut info,
                    core::mem::size_of::<MEMORY_BASIC_INFORMATION>(),
                ) != 0
                {
                    return Some(info.RegionSize);
                }
            }
        }
        None
    }
}

impl Drop for ShmRegion {
    fn drop(&mut self) {
        // SAFETY: `self` has exclusive access during drop and owns `ptr`/`handle` according
        // to `owns_mapping` and `owns_handle`.
        unsafe {
            #[cfg(unix)]
            {
                if self.owns_mapping {
                    libc::munmap(self.map_ptr.as_ptr().cast(), self.map_len);
                }
                if self.owns_handle && self.handle != INVALID_HANDLE {
                    libc::close(self.handle);
                }
                let unlink_opt = if self.unlink_disarmed.load(Ordering::Acquire) {
                    None
                } else {
                    self.unlink_name
                        .get_mut()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                };
                if let Some(name) = unlink_opt {
                    if let Ok(s) = name.to_str() {
                        crate::cleanup::unregister_owned(s);
                    }
                    if name.as_bytes().starts_with(b"/tmp/vtb-") {
                        let _ = libc::unlink(name.as_ptr());
                    } else {
                        let _ = libc::shm_unlink(name.as_ptr());
                    }
                }
            }
            #[cfg(windows)]
            {
                use windows_sys::Win32::Foundation::CloseHandle;
                use windows_sys::Win32::System::Memory::{
                    MEMORY_MAPPED_VIEW_ADDRESS, UnmapViewOfFile,
                };

                if self.counted_peer
                    && let Some(off) = self.owner_header_offset
                {
                    // SAFETY: `off` points to `ShmOwnerPage` within the live mapping before `UnmapViewOfFile`.
                    let owner_page = &*(self.map_ptr.as_ptr().add(off) as *const ShmOwnerPage);
                    owner_page.active_peers.fetch_sub(1, Ordering::SeqCst);
                    self.counted_peer = false;
                }
                if self.owns_mapping {
                    UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                        Value: self.map_ptr.as_ptr().cast(),
                    });
                }
                let handle = self.handle.swap(std::ptr::null_mut(), Ordering::AcqRel);
                let owns_handle = self.owns_handle.swap(false, Ordering::AcqRel);
                if owns_handle && !handle.is_null() {
                    CloseHandle(handle);
                }
                let unlink_opt = if self.unlink_disarmed.load(Ordering::Acquire) {
                    None
                } else {
                    self.unlink_state
                        .get_mut()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                };
                if let Some(target) = unlink_opt {
                    match target {
                        windows::WindowsUnlinkTarget::Section { reg_name } => {
                            crate::cleanup::unregister_owned(&reg_name);
                        }
                        windows::WindowsUnlinkTarget::TempFile(path) => {
                            crate::cleanup::unregister_owned(&path);
                            let _ = std::fs::remove_file(path);
                        }
                    }
                }
            }
        }
    }
}

/// Return `true` when `/dev/shm` has at least `min_free_bytes` available (or on non-Linux hosts).
pub fn dev_shm_has_headroom(min_free_bytes: usize) -> bool {
    // SAFETY: `libc::statvfs` is POD valid when zero-initialized and `c"/dev/shm"` is a static NUL-terminated C string.
    #[cfg(target_os = "linux")]
    unsafe {
        let mut st: libc::statvfs = core::mem::zeroed();
        if libc::statvfs(c"/dev/shm".as_ptr(), &mut st) == 0 {
            let avail = (st.f_bavail as u64).saturating_mul(st.f_frsize as u64);
            return avail >= min_free_bytes as u64;
        }
    }
    let _ = min_free_bytes;
    true
}

fn align_to_page(size: usize) -> Result<usize, ShmError> {
    let page = os_page_size()?;
    size.div_ceil(page)
        .checked_mul(page)
        .ok_or(ShmError::InvalidSize)
}

/// Return the operating system virtual memory page size in bytes.
pub fn os_page_size() -> Result<usize, ShmError> {
    #[cfg(unix)]
    // SAFETY: `libc::sysconf(_SC_PAGESIZE)` is a thread-safe POSIX query taking no pointers.
    unsafe {
        let size = libc::sysconf(libc::_SC_PAGESIZE);
        if size <= 0 {
            return Err(ShmError::InvalidSize);
        }
        Ok(size as usize)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::SystemInformation::{GetSystemInfo, SYSTEM_INFO};
        // SAFETY: `SYSTEM_INFO` is plain-old-data valid when zero-initialized.
        unsafe {
            let mut info: SYSTEM_INFO = core::mem::zeroed();
            GetSystemInfo(&mut info);
            if info.dwPageSize == 0 {
                return Err(ShmError::InvalidSize);
            }
            Ok(info.dwPageSize as usize)
        }
    }
}

#[cfg(test)]
pub(crate) fn unique_test_shm_name(prefix: &str) -> String {
    static TEST_SHM_SEQ: AtomicU64 = AtomicU64::new(0);
    let pid = std::process::id();
    let seq = TEST_SHM_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    format!("{prefix}-{pid:x}-{seq:x}-{nanos:x}")
}

#[cfg(all(test, unix))]
type MagicWaitSignal = Arc<(Mutex<bool>, std::sync::Condvar)>;

#[cfg(all(test, unix))]
std::thread_local! {
    static MAGIC_WAIT_HOOK: std::cell::RefCell<Option<MagicWaitSignal>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, unix))]
fn notify_magic_wait_hook() {
    MAGIC_WAIT_HOOK.with(|hook| {
        if let Some(pair) = hook.borrow().as_ref() {
            let (lock, cvar) = &**pair;
            let mut waited = lock.lock().unwrap_or_else(|e| e.into_inner());
            *waited = true;
            cvar.notify_all();
        }
    });
}

#[cfg(test)]
mod in_process_tests {
    use super::*;

    #[test]
    fn create_in_process_allocates_page_aligned_zeroed_region_and_supports_capsule() {
        assert!(matches!(
            ShmRegion::create_in_process(0),
            Err(ShmError::InvalidSize)
        ));

        let page = os_page_size().expect("page size");
        let mut region = ShmRegion::create_in_process(128).expect("create in-process region");
        assert_eq!(region.len(), page);
        assert_eq!((region.as_ptr() as usize) % page, 0);
        #[cfg(unix)]
        assert!(region.handle().is_none());

        // SAFETY: `region` is exclusively owned in this unit test.
        let slice = unsafe { region.as_mut_slice() };
        assert!(slice.iter().all(|&b| b == 0));
        slice[..8].copy_from_slice(b"VTBARROW");

        #[cfg(any(unix, windows))]
        assert!(!region.unlink_now());

        let arc = Arc::new(region);
        let weak = Arc::downgrade(&arc);
        let capsule = ShmCapsule::from_arc(arc);
        assert_eq!(capsule.len, page);
        let ctx = capsule.ctx.swap(std::ptr::null_mut(), Ordering::AcqRel);
        assert!(!ctx.is_null());
        if let Some(unlink_fn) = capsule.unlink_fn {
            // SAFETY: `ctx` points to a live `Arc<ShmRegion>` owned by this test until `drop_fn`.
            assert!(!unsafe { unlink_fn(ctx) });
        }
        // SAFETY: `ctx` was claimed once above and is dropped once here.
        unsafe {
            (capsule.drop_fn)(ctx);
        }
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn shm_error_is_permission_error_classifies_os_codes() {
        for kind in [
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::ReadOnlyFilesystem,
            io::ErrorKind::Unsupported,
        ] {
            assert!(ShmError::Sys(io::Error::new(kind, "denied")).is_permission_error());
        }
        #[cfg(unix)]
        {
            for code in [libc::EPERM, libc::EACCES, libc::EROFS, libc::ENOSYS] {
                assert!(ShmError::Sys(io::Error::from_raw_os_error(code)).is_permission_error());
            }
            for code in [libc::EIO, libc::ENOENT, libc::ENOMEM] {
                assert!(
                    !ShmError::Sys(io::Error::from_raw_os_error(code)).is_permission_error(),
                    "unexpected permission match for errno {code}"
                );
            }
        }
        #[cfg(windows)]
        {
            let access_denied = windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED as i32;
            assert!(
                ShmError::Sys(io::Error::from_raw_os_error(access_denied)).is_permission_error()
            );
        }
        assert!(!ShmError::InvalidSize.is_permission_error());
        assert!(!ShmError::MapFailed.is_permission_error());
    }

    #[cfg(unix)]
    #[test]
    fn create_in_process_is_shared_across_fork() {
        let region = ShmRegion::create_in_process(64).expect("create in-process region");
        assert!(region.owner_pid().is_none());
        let word_ptr = region.as_ptr().cast::<AtomicU64>();
        // SAFETY: `region` is page-aligned and at least 64 bytes, so `word_ptr` is aligned and valid.
        let word = unsafe { &*word_ptr };
        word.store(1, Ordering::SeqCst);

        // SAFETY: The child performs only an atomic store and async-signal-safe `_exit(0)`
        // without allocating, unwinding, or acquiring any mutex inherited from other threads.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed: {}", io::Error::last_os_error());
        if pid == 0 {
            word.store(0xCAFE_BABE_DEAD_BEEF, Ordering::Release);
            // SAFETY: Terminate the forked child immediately without running destructors.
            unsafe { libc::_exit(0) };
        }

        let mut status = 0;
        loop {
            // SAFETY: `pid` is the live child returned by `fork` and `status` is valid writable storage.
            let rc = unsafe { libc::waitpid(pid, &mut status, 0) };
            if rc == pid {
                break;
            }
            let err = io::Error::last_os_error();
            assert_eq!(
                err.raw_os_error(),
                Some(libc::EINTR),
                "waitpid failed: {err}"
            );
        }
        assert!(libc::WIFEXITED(status));
        assert_eq!(libc::WEXITSTATUS(status), 0);
        assert_eq!(word.load(Ordering::Acquire), 0xCAFE_BABE_DEAD_BEEF);
    }
}
