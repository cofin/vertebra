use core::ptr::NonNull;
use std::io;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicPtr, Ordering};

use super::{
    INIT_WAIT_TIMEOUT_MS, NamedAttach, PeerAuthPolicy, SHM_INIT_PENDING, SHM_INIT_READY,
    SHM_INIT_REAPING, SHM_NAME_MAX_LEN, SHM_OWNER_MAGIC, ShmError, ShmOwnerPage, ShmRegion,
    align_to_page, os_page_size,
};

#[derive(Debug)]
pub(super) enum WindowsUnlinkTarget {
    Section { reg_name: String },
    TempFile(String),
}

/// Read-only view mapped from a Windows file-mapping handle, unmapped automatically on drop.
pub struct WinReadOnlyView {
    ptr: NonNull<u8>,
    len: usize,
}

// SAFETY: `WinReadOnlyView` exposes immutable bytes from a read-only Windows mapped view.
unsafe impl Send for WinReadOnlyView {}
// SAFETY: Shared references only expose immutable byte slices until `Drop` unmaps the view.
unsafe impl Sync for WinReadOnlyView {}

impl WinReadOnlyView {
    /// Map `handle` read-only and query its mapped region size via `VirtualQuery`.
    ///
    /// # Safety
    ///
    /// Caller must pass a valid, open Windows file-mapping handle.
    pub unsafe fn map(handle: RawHandle) -> io::Result<Self> {
        use windows_sys::Win32::Foundation::GetLastError;
        use windows_sys::Win32::System::Memory::{
            FILE_MAP_READ, MEMORY_BASIC_INFORMATION, MapViewOfFile, UnmapViewOfFile, VirtualQuery,
        };

        // SAFETY: Caller guarantees `handle` is an open file-mapping handle; `0` maps the full section.
        let view = unsafe { MapViewOfFile(handle, FILE_MAP_READ, 0, 0, 0) };
        let ptr = view.Value.cast::<u8>();
        if ptr.is_null() {
            // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
            return Err(io::Error::from_raw_os_error(
                unsafe { GetLastError() } as i32
            ));
        }
        // SAFETY: `MEMORY_BASIC_INFORMATION` is POD valid when zero-initialized and `ptr` is mapped.
        let mut info: MEMORY_BASIC_INFORMATION = unsafe { core::mem::zeroed() };
        // SAFETY: `ptr` is a live mapped view address returned by `MapViewOfFile`.
        let queried = unsafe {
            VirtualQuery(
                ptr.cast(),
                &mut info,
                core::mem::size_of::<MEMORY_BASIC_INFORMATION>(),
            )
        };
        if queried == 0 {
            // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
            let err = io::Error::from_raw_os_error(unsafe { GetLastError() } as i32);
            // SAFETY: `view` was mapped above and is unmapped on error.
            unsafe {
                UnmapViewOfFile(view);
            }
            return Err(err);
        }
        let nn =
            NonNull::new(ptr).ok_or_else(|| io::Error::other("MapViewOfFile returned null"))?;
        Ok(Self {
            ptr: nn,
            len: info.RegionSize,
        })
    }

    /// Mapped region size in bytes reported by `VirtualQuery`.
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Return `true` when the mapped view has zero length.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Borrow the mapped bytes as a read-only slice.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: `self.ptr` is a live read-only mapped view of `self.len` bytes until drop.
        unsafe { core::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    /// Borrow the base pointer of the read-only mapped view.
    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr().cast_const()
    }
}

impl Drop for WinReadOnlyView {
    fn drop(&mut self) {
        use windows_sys::Win32::System::Memory::{MEMORY_MAPPED_VIEW_ADDRESS, UnmapViewOfFile};

        // SAFETY: `self.ptr` was returned by `MapViewOfFile` and is unmapped exactly once on drop.
        unsafe {
            let _ = UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                Value: self.ptr.as_ptr().cast(),
            });
        }
    }
}

/// Close a raw Windows handle via `windows-sys`.
///
/// # Safety
///
/// Caller must pass a valid, uniquely owned Win32 handle that is not closed elsewhere.
pub unsafe fn win_close_handle(handle: RawHandle) -> io::Result<()> {
    use windows_sys::Win32::Foundation::CloseHandle;

    if handle.is_null() {
        return Err(io::Error::from_raw_os_error(6));
    }
    // SAFETY: Caller guarantees `handle` is valid and exclusively owned here.
    if unsafe { CloseHandle(handle) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Duplicate a Windows handle within the current process with `DUPLICATE_SAME_ACCESS`.
///
/// # Safety
///
/// Caller must pass a valid, open Win32 handle.
pub unsafe fn win_duplicate_handle(handle: RawHandle) -> io::Result<OwnedHandle> {
    use windows_sys::Win32::Foundation::{DUPLICATE_SAME_ACCESS, DuplicateHandle, FALSE};
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    if handle.is_null() {
        return Err(io::Error::from_raw_os_error(6));
    }
    let mut dup: RawHandle = std::ptr::null_mut();
    // SAFETY: `GetCurrentProcess` returns a pseudo-handle; caller guarantees `handle` is valid.
    let ok = unsafe {
        let cur = GetCurrentProcess();
        DuplicateHandle(cur, handle, cur, &mut dup, 0, FALSE, DUPLICATE_SAME_ACCESS)
    };
    if ok == 0 || dup.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `dup` is a freshly duplicated valid Win32 handle uniquely owned here.
    Ok(unsafe { OwnedHandle::from_raw_handle(dup) })
}

impl ShmRegion {
    /// Map an open Windows file into a read/write shared-memory region of `size` bytes.
    pub fn map_file_handle(file: &std::fs::File, size: usize) -> Result<Self, ShmError> {
        use windows_sys::Win32::Foundation::{CloseHandle, GetLastError};
        use windows_sys::Win32::System::Memory::{
            CreateFileMappingW, FILE_MAP_ALL_ACCESS, MapViewOfFile, PAGE_READWRITE,
        };

        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        let size_u64 = size as u64;
        // SAFETY: `file.as_raw_handle()` is an open read/write file handle backed by at least `size` bytes.
        let handle = unsafe {
            CreateFileMappingW(
                file.as_raw_handle(),
                std::ptr::null_mut(),
                PAGE_READWRITE,
                (size_u64 >> 32) as u32,
                (size_u64 & 0xFFFF_FFFF) as u32,
                std::ptr::null(),
            )
        };
        if handle.is_null() {
            // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
            return Err(io::Error::from_raw_os_error(unsafe { GetLastError() } as i32).into());
        }
        // SAFETY: `handle` is a newly created valid file-mapping handle sized to `size` bytes.
        let view = unsafe { MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, size) };
        let ptr = view.Value.cast::<u8>();
        if ptr.is_null() {
            // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
            let err = io::Error::from_raw_os_error(unsafe { GetLastError() } as i32);
            // SAFETY: `handle` was created above and must be closed on map failure.
            unsafe {
                CloseHandle(handle);
            }
            return Err(err.into());
        }
        let nn_ptr = NonNull::new(ptr).ok_or(ShmError::MapFailed)?;
        Ok(Self {
            ptr: nn_ptr,
            len: size,
            map_ptr: nn_ptr,
            map_len: size,
            owner_header_offset: None,
            is_named: false,
            unlink_disarmed: AtomicBool::new(false),
            handle: AtomicPtr::new(handle),
            owns_handle: AtomicBool::new(true),
            owns_mapping: true,
            counted_peer: false,
            unlink_state: Mutex::new(None),
        })
    }

    /// Open an existing named region or temp-backed overflow segment on Windows while enforcing
    /// `policy`. Only [`PeerAuthPolicy::SameUid`] is supported on Windows.
    pub fn open_named_with_policy(
        name: &str,
        size: usize,
        policy: &PeerAuthPolicy,
    ) -> Result<Self, ShmError> {
        match policy {
            PeerAuthPolicy::SameUid => Self::open_named(name, size),
            PeerAuthPolicy::AllowGid(_) | PeerAuthPolicy::AllowUids(_) => Err(
                ShmError::UnsupportedPolicy("Unix-only peer auth policy is unsupported on Windows"),
            ),
        }
    }

    /// Open an existing named region or temp-backed overflow segment on Windows.
    pub fn open_named(name: &str, size: usize) -> Result<Self, ShmError> {
        use windows_sys::Win32::Foundation::{CloseHandle, ERROR_FILE_NOT_FOUND, GetLastError};
        use windows_sys::Win32::System::Memory::{
            CreateFileMappingW, FILE_MAP_ALL_ACCESS, MEMORY_BASIC_INFORMATION, MapViewOfFile,
            OpenFileMappingW, PAGE_READWRITE, UnmapViewOfFile, VirtualQuery,
        };

        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        let req_user_len = align_to_page(size)?;
        let page = os_page_size()?;
        let start = std::time::Instant::now();
        let deadline = std::time::Duration::from_millis(INIT_WAIT_TIMEOUT_MS);

        if is_windows_temp_vtb_path(name) {
            loop {
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .share_mode(7)
                    .open(name)?;
                let file_len =
                    usize::try_from(file.metadata()?.len()).map_err(|_| ShmError::InvalidSize)?;
                if file_len == 0 {
                    drop(file);
                    if start.elapsed() >= deadline {
                        return Err(ShmError::InitTimeout);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                    continue;
                }
                if file_len < req_user_len {
                    return Err(ShmError::InvalidSize);
                }
                // SAFETY: `file.as_raw_handle()` is an open read/write file handle with at least `req_user_len` bytes.
                let handle = unsafe {
                    CreateFileMappingW(
                        file.as_raw_handle(),
                        std::ptr::null_mut(),
                        PAGE_READWRITE,
                        0,
                        0,
                        std::ptr::null(),
                    )
                };
                if handle.is_null() {
                    // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
                    return Err(
                        io::Error::from_raw_os_error(unsafe { GetLastError() } as i32).into(),
                    );
                }
                // SAFETY: `handle` is a valid non-null file-mapping object backed by at least `req_user_len` bytes.
                let view =
                    unsafe { MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, req_user_len) };
                let ptr = view.Value.cast::<u8>();
                if ptr.is_null() {
                    // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
                    let err = io::Error::from_raw_os_error(unsafe { GetLastError() } as i32);
                    // SAFETY: `handle` was created above and must be closed on map failure.
                    unsafe {
                        CloseHandle(handle);
                    }
                    return Err(err.into());
                }
                let ptr = NonNull::new(ptr).ok_or(ShmError::MapFailed)?;
                return Ok(Self {
                    ptr,
                    len: req_user_len,
                    map_ptr: ptr,
                    map_len: req_user_len,
                    owner_header_offset: None,
                    is_named: true,
                    unlink_disarmed: AtomicBool::new(false),
                    handle: AtomicPtr::new(handle),
                    owns_handle: AtomicBool::new(true),
                    owns_mapping: true,
                    counted_peer: false,
                    unlink_state: Mutex::new(None),
                });
            }
        }

        let (_local_name, wide) = normalize_windows_shm_name(name)?;
        loop {
            // SAFETY: `wide` is a NUL-terminated UTF-16 `Local\...` object name.
            let handle = unsafe { OpenFileMappingW(FILE_MAP_ALL_ACCESS, 0, wide.as_ptr()) };
            if handle.is_null() {
                // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
                return Err(io::Error::from_raw_os_error(unsafe { GetLastError() } as i32).into());
            }
            // SAFETY: `handle` is a valid non-null section handle; `dwNumberOfBytesToMap = 0` maps the full section.
            let view = unsafe { MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, 0) };
            let ptr = view.Value.cast::<u8>();
            if ptr.is_null() {
                // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
                let err = io::Error::from_raw_os_error(unsafe { GetLastError() } as i32);
                // SAFETY: `handle` was opened above and is closed on `MapViewOfFile` failure.
                unsafe {
                    CloseHandle(handle);
                }
                return Err(err.into());
            }
            // SAFETY: `MEMORY_BASIC_INFORMATION` is POD valid when zero-initialized and `ptr` is mapped.
            let file_len = unsafe {
                let mut info: MEMORY_BASIC_INFORMATION = core::mem::zeroed();
                if VirtualQuery(
                    ptr.cast(),
                    &mut info,
                    core::mem::size_of::<MEMORY_BASIC_INFORMATION>(),
                ) == 0
                {
                    let err = io::Error::from_raw_os_error(GetLastError() as i32);
                    UnmapViewOfFile(view);
                    CloseHandle(handle);
                    return Err(err.into());
                }
                info.RegionSize
            };
            let nn_ptr = NonNull::new(ptr).ok_or(ShmError::MapFailed)?;
            let mut region = Self {
                ptr: nn_ptr,
                len: file_len,
                map_ptr: nn_ptr,
                map_len: file_len,
                owner_header_offset: None,
                is_named: true,
                unlink_disarmed: AtomicBool::new(false),
                handle: AtomicPtr::new(handle),
                owns_handle: AtomicBool::new(true),
                owns_mapping: true,
                counted_peer: false,
                unlink_state: Mutex::new(None),
            };
            if file_len < page * 2 || !file_len.is_multiple_of(page) {
                if file_len < req_user_len {
                    drop(region);
                    return Err(ShmError::InvalidSize);
                }
                region.len = req_user_len;
                return Ok(region);
            }
            let trailer_off = file_len - page;
            // SAFETY: `trailer_off` is page-aligned within `0..file_len` with at least one full page.
            let owner_page =
                unsafe { &*(region.ptr.as_ptr().add(trailer_off) as *const ShmOwnerPage) };
            if owner_page.magic.load(Ordering::Acquire) != SHM_OWNER_MAGIC {
                drop(region);
                if start.elapsed() >= deadline {
                    return Err(ShmError::InitTimeout);
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }
            let state = owner_page.header.init_state.load(Ordering::SeqCst);
            if state == SHM_INIT_PENDING || state == SHM_INIT_REAPING {
                let pid = owner_page.header.owner_pid.load(Ordering::Acquire);
                if state == SHM_INIT_PENDING && pid != 0 && !is_pid_alive(pid) {
                    drop(region);
                    return Err(io::Error::from_raw_os_error(ERROR_FILE_NOT_FOUND as i32).into());
                }
                drop(region);
                if start.elapsed() >= deadline {
                    return Err(ShmError::InitTimeout);
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }
            if state != SHM_INIT_READY {
                drop(region);
                return Err(ShmError::InvalidSize);
            }
            // Register peer before re-checking `init_state` (`SeqCst` Dekker handshake with
            // `reinit_dead_windows_section`) so a concurrent reinitializer never zeroes live memory.
            owner_page.active_peers.fetch_add(1, Ordering::SeqCst);
            if owner_page.header.init_state.load(Ordering::SeqCst) != SHM_INIT_READY {
                owner_page.active_peers.fetch_sub(1, Ordering::SeqCst);
                drop(region);
                if start.elapsed() >= deadline {
                    return Err(ShmError::InitTimeout);
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }
            region.owner_header_offset = Some(trailer_off);
            region.counted_peer = true;
            let Ok(available_user_len) =
                usize::try_from(owner_page.user_len.load(Ordering::Acquire))
            else {
                drop(region);
                return Err(ShmError::InvalidSize);
            };
            if available_user_len == 0 || available_user_len > trailer_off {
                drop(region);
                return Err(ShmError::InvalidSize);
            }
            if available_user_len < req_user_len {
                let pid = owner_page.header.owner_pid.load(Ordering::Acquire);
                drop(region);
                if pid != 0 && is_pid_alive(pid) {
                    return Err(ShmError::InUse { owner_pid: pid });
                }
                return Err(ShmError::InvalidSize);
            }
            region.len = available_user_len;
            return Ok(region);
        }
    }

    fn try_create_or_attach_windows_section(
        name: &str,
        wide: &[u16],
        user_len: usize,
        page: usize,
        generation: u64,
    ) -> Result<Result<Self, Self>, ShmError> {
        use windows_sys::Win32::Foundation::{
            CloseHandle, ERROR_ALREADY_EXISTS, GetLastError, INVALID_HANDLE_VALUE,
        };
        use windows_sys::Win32::System::Memory::{
            CreateFileMappingW, FILE_MAP_ALL_ACCESS, MEMORY_BASIC_INFORMATION, MapViewOfFile,
            PAGE_READWRITE, UnmapViewOfFile, VirtualQuery,
        };

        let total_len = user_len.checked_add(page).ok_or(ShmError::InvalidSize)?;
        let total_u64 = total_len as u64;
        // SAFETY: `wide` is a NUL-terminated UTF-16 `Local\...` object name; `INVALID_HANDLE_VALUE`
        // creates a pagefile-backed named section of `total_len` bytes.
        let handle = unsafe {
            CreateFileMappingW(
                INVALID_HANDLE_VALUE,
                std::ptr::null_mut(),
                PAGE_READWRITE,
                (total_u64 >> 32) as u32,
                (total_u64 & 0xFFFF_FFFF) as u32,
                wide.as_ptr(),
            )
        };
        // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
        let last_err = unsafe { GetLastError() };
        if handle.is_null() {
            return Err(io::Error::from_raw_os_error(last_err as i32).into());
        }
        if last_err != ERROR_ALREADY_EXISTS {
            // SAFETY: `handle` is a newly created section handle sized to `total_len` bytes.
            let view = unsafe { MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, total_len) };
            let ptr = view.Value.cast::<u8>();
            if ptr.is_null() {
                // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
                let err = io::Error::from_raw_os_error(unsafe { GetLastError() } as i32);
                // SAFETY: `handle` was created above and must be closed on map failure.
                unsafe {
                    CloseHandle(handle);
                }
                return Err(err.into());
            }
            let trailer_off = user_len;
            // SAFETY: `trailer_off` points to the page-aligned trailer within `0..total_len`.
            let owner_page = unsafe { &*(ptr.add(trailer_off) as *const ShmOwnerPage) };
            owner_page
                .header
                .init_state
                .store(SHM_INIT_PENDING, Ordering::Relaxed);
            owner_page
                .header
                .owner_pid
                .store(std::process::id(), Ordering::Relaxed);
            owner_page
                .header
                .owner_generation
                .store(generation, Ordering::Relaxed);
            owner_page
                .user_len
                .store(user_len as u64, Ordering::Relaxed);
            owner_page.active_peers.store(0, Ordering::Relaxed);
            owner_page.magic.store(SHM_OWNER_MAGIC, Ordering::Release);
            let nn_ptr = NonNull::new(ptr).ok_or(ShmError::MapFailed)?;
            return Ok(Ok(Self {
                ptr: nn_ptr,
                len: user_len,
                map_ptr: nn_ptr,
                map_len: total_len,
                owner_header_offset: Some(trailer_off),
                is_named: true,
                unlink_disarmed: AtomicBool::new(false),
                handle: AtomicPtr::new(handle),
                owns_handle: AtomicBool::new(true),
                owns_mapping: true,
                counted_peer: false,
                unlink_state: Mutex::new(Some(WindowsUnlinkTarget::Section {
                    reg_name: name.to_owned(),
                })),
            }));
        }

        // SAFETY: `handle` refers to an existing section; `dwNumberOfBytesToMap = 0` maps all of it.
        let view = unsafe { MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, 0) };
        let ptr = view.Value.cast::<u8>();
        if ptr.is_null() {
            // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
            let err = io::Error::from_raw_os_error(unsafe { GetLastError() } as i32);
            // SAFETY: `handle` was opened above and is closed on map failure.
            unsafe {
                CloseHandle(handle);
            }
            return Err(err.into());
        }
        // SAFETY: `MEMORY_BASIC_INFORMATION` is POD valid when zero-initialized and `ptr` is mapped.
        let file_len = unsafe {
            let mut info: MEMORY_BASIC_INFORMATION = core::mem::zeroed();
            if VirtualQuery(
                ptr.cast(),
                &mut info,
                core::mem::size_of::<MEMORY_BASIC_INFORMATION>(),
            ) == 0
            {
                let err = io::Error::from_raw_os_error(GetLastError() as i32);
                UnmapViewOfFile(view);
                CloseHandle(handle);
                return Err(err.into());
            }
            info.RegionSize
        };
        let nn_ptr = NonNull::new(ptr).ok_or(ShmError::MapFailed)?;
        Ok(Err(Self {
            ptr: nn_ptr,
            len: file_len,
            map_ptr: nn_ptr,
            map_len: file_len,
            owner_header_offset: None,
            is_named: true,
            unlink_disarmed: AtomicBool::new(false),
            handle: AtomicPtr::new(handle),
            owns_handle: AtomicBool::new(true),
            owns_mapping: true,
            counted_peer: false,
            unlink_state: Mutex::new(None),
        }))
    }

    fn reinit_dead_windows_section<F>(
        existing: &mut Self,
        name: &str,
        req_user_len: usize,
        trailer_off: usize,
        owner_gen: u64,
        expected_state: u32,
        init_opt: &mut Option<F>,
    ) -> Result<bool, ShmError>
    where
        F: FnOnce(&mut ShmRegion) -> Result<(), ShmError>,
    {
        // SAFETY: `trailer_off` is page-aligned within `0..existing.map_len`.
        let owner_page =
            unsafe { &*(existing.map_ptr.as_ptr().add(trailer_off) as *const ShmOwnerPage) };
        if owner_page.active_peers.load(Ordering::SeqCst) > 0 {
            return Ok(false);
        }
        if owner_page
            .header
            .init_state
            .compare_exchange(
                expected_state,
                SHM_INIT_REAPING,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            return Ok(false);
        }
        // Re-check `active_peers` after publishing `SHM_INIT_REAPING` so we never zero a
        // section that a surviving peer attached to just before the CAS.
        if owner_page.active_peers.load(Ordering::SeqCst) > 0 {
            owner_page
                .header
                .init_state
                .store(expected_state, Ordering::SeqCst);
            return Ok(false);
        }
        // SAFETY: Holding `SHM_INIT_REAPING` with `active_peers == 0` grants exclusive write access
        // to the user payload region `0..trailer_off`; trailer fields use atomics through `&ShmOwnerPage`.
        unsafe {
            core::ptr::write_bytes(existing.map_ptr.as_ptr(), 0, trailer_off);
        }
        owner_page
            .header
            .owner_pid
            .store(std::process::id(), Ordering::Relaxed);
        owner_page
            .header
            .owner_generation
            .store(owner_gen.wrapping_add(1), Ordering::Relaxed);
        owner_page
            .user_len
            .store(req_user_len as u64, Ordering::Release);
        owner_page
            .header
            .init_state
            .store(SHM_INIT_PENDING, Ordering::Release);
        existing.len = req_user_len;
        existing.owner_header_offset = Some(trailer_off);
        *existing
            .unlink_state
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some(WindowsUnlinkTarget::Section {
                reg_name: name.to_owned(),
            });
        if let Some(init_fn) = init_opt.take()
            && let Err(err) = init_fn(existing)
        {
            existing.reset_owner_on_init_failure();
            return Err(err);
        }
        existing.mark_owner_ready();
        crate::cleanup::register_owned(name);
        Ok(true)
    }

    /// Create a named shared-memory region on Windows, running `init` before publishing readiness.
    pub(crate) fn create_named_with(
        name: &str,
        size: usize,
        init: impl FnOnce(&mut ShmRegion) -> Result<(), ShmError>,
    ) -> Result<Self, ShmError> {
        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        let req_user_len = align_to_page(size)?;
        let page = os_page_size()?;
        let (_local_name, wide) = normalize_windows_shm_name(name)?;
        let start = std::time::Instant::now();
        let deadline = std::time::Duration::from_millis(INIT_WAIT_TIMEOUT_MS);
        let mut init_opt = Some(init);
        let mut generation = 1u64;

        loop {
            match Self::try_create_or_attach_windows_section(
                name,
                &wide,
                req_user_len,
                page,
                generation,
            )? {
                Ok(mut region) => {
                    if let Some(init_fn) = init_opt.take()
                        && let Err(err) = init_fn(&mut region)
                    {
                        region.reset_owner_on_init_failure();
                        return Err(err);
                    }
                    region.mark_owner_ready();
                    crate::cleanup::register_owned(name);
                    return Ok(region);
                }
                Err(mut existing) => {
                    let file_len = existing.map_len;
                    if file_len < page * 2 || !file_len.is_multiple_of(page) {
                        drop(existing);
                        return Err(ShmError::InvalidSize);
                    }
                    let trailer_off = file_len - page;
                    // SAFETY: `trailer_off` is page-aligned within `0..file_len`.
                    let owner_page = unsafe {
                        &*(existing.map_ptr.as_ptr().add(trailer_off) as *const ShmOwnerPage)
                    };
                    if owner_page.magic.load(Ordering::Acquire) != SHM_OWNER_MAGIC {
                        drop(existing);
                        if start.elapsed() >= deadline {
                            return Err(ShmError::InitTimeout);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(1));
                        continue;
                    }
                    let state = owner_page.header.init_state.load(Ordering::Acquire);
                    let pid = owner_page.header.owner_pid.load(Ordering::Acquire);
                    let owner_gen = owner_page.header.owner_generation.load(Ordering::Acquire);
                    let peers = owner_page.active_peers.load(Ordering::Acquire);
                    if (state == SHM_INIT_PENDING || state == SHM_INIT_READY)
                        && (pid == 0 || !is_pid_alive(pid))
                    {
                        if peers > 0 {
                            drop(existing);
                            return Err(ShmError::InUse { owner_pid: pid });
                        }
                        if trailer_off < req_user_len {
                            drop(existing);
                            if start.elapsed() >= deadline {
                                return Err(ShmError::InvalidSize);
                            }
                            std::thread::sleep(std::time::Duration::from_millis(1));
                            continue;
                        }
                        if Self::reinit_dead_windows_section(
                            &mut existing,
                            name,
                            req_user_len,
                            trailer_off,
                            owner_gen,
                            state,
                            &mut init_opt,
                        )? {
                            return Ok(existing);
                        }
                        drop(existing);
                        generation = generation.max(owner_gen.wrapping_add(1));
                        if start.elapsed() >= deadline {
                            return Err(ShmError::InitTimeout);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(1));
                        continue;
                    }
                    if state == SHM_INIT_PENDING || state == SHM_INIT_REAPING {
                        drop(existing);
                        if start.elapsed() >= deadline {
                            if pid != 0 && is_pid_alive(pid) {
                                return Err(ShmError::InUse { owner_pid: pid });
                            }
                            return Err(ShmError::InitTimeout);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(1));
                        continue;
                    }
                    if state == SHM_INIT_READY {
                        drop(existing);
                        return Err(ShmError::InUse { owner_pid: pid });
                    }
                    drop(existing);
                    return Err(ShmError::InvalidSize);
                }
            }
        }
    }

    /// Create a named shared-memory region on Windows.
    pub fn create_named(name: &str, size: usize) -> Result<Self, ShmError> {
        Self::create_named_with(name, size, |_| Ok(()))
    }

    /// Create a named shared-memory region on Windows enforcing `policy`.
    /// Only [`PeerAuthPolicy::SameUid`] is supported on Windows.
    pub fn create_named_with_policy(
        name: &str,
        size: usize,
        policy: &PeerAuthPolicy,
    ) -> Result<Self, ShmError> {
        match policy {
            PeerAuthPolicy::SameUid => Self::create_named(name, size),
            PeerAuthPolicy::AllowGid(_) | PeerAuthPolicy::AllowUids(_) => Err(
                ShmError::UnsupportedPolicy("Unix-only peer auth policy is unsupported on Windows"),
            ),
        }
    }

    /// Atomically open an existing initialized named segment or create and initialize it once on Windows.
    pub fn open_or_create_named(
        name: &str,
        size: usize,
        init: impl FnOnce(&mut ShmRegion) -> Result<(), ShmError>,
    ) -> Result<NamedAttach, ShmError> {
        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        let req_user_len = align_to_page(size)?;
        let page = os_page_size()?;
        let (_local_name, wide) = normalize_windows_shm_name(name)?;
        let start = std::time::Instant::now();
        let deadline = std::time::Duration::from_millis(INIT_WAIT_TIMEOUT_MS);
        let mut init_opt = Some(init);
        let mut generation = 1u64;

        loop {
            match Self::try_create_or_attach_windows_section(
                name,
                &wide,
                req_user_len,
                page,
                generation,
            )? {
                Ok(mut region) => {
                    if let Some(init_fn) = init_opt.take()
                        && let Err(err) = init_fn(&mut region)
                    {
                        region.reset_owner_on_init_failure();
                        return Err(err);
                    }
                    region.mark_owner_ready();
                    crate::cleanup::register_owned(name);
                    return Ok(NamedAttach::Created(region));
                }
                Err(mut existing) => {
                    let file_len = existing.map_len;
                    if file_len < page * 2 || !file_len.is_multiple_of(page) {
                        drop(existing);
                        return Err(ShmError::InvalidSize);
                    }
                    let trailer_off = file_len - page;
                    // SAFETY: `trailer_off` is page-aligned within `0..file_len`.
                    let owner_page = unsafe {
                        &*(existing.map_ptr.as_ptr().add(trailer_off) as *const ShmOwnerPage)
                    };
                    if owner_page.magic.load(Ordering::Acquire) != SHM_OWNER_MAGIC {
                        drop(existing);
                        if start.elapsed() >= deadline {
                            return Err(ShmError::InitTimeout);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(1));
                        continue;
                    }
                    let state = owner_page.header.init_state.load(Ordering::SeqCst);
                    let pid = owner_page.header.owner_pid.load(Ordering::Acquire);
                    let owner_gen = owner_page.header.owner_generation.load(Ordering::Acquire);
                    let peers = owner_page.active_peers.load(Ordering::Acquire);
                    if (state == SHM_INIT_PENDING || state == SHM_INIT_READY)
                        && (pid == 0 || !is_pid_alive(pid))
                        && (state == SHM_INIT_PENDING || peers == 0)
                    {
                        if trailer_off < req_user_len {
                            drop(existing);
                            if start.elapsed() >= deadline {
                                return Err(ShmError::InvalidSize);
                            }
                            std::thread::sleep(std::time::Duration::from_millis(1));
                            continue;
                        }
                        if Self::reinit_dead_windows_section(
                            &mut existing,
                            name,
                            req_user_len,
                            trailer_off,
                            owner_gen,
                            state,
                            &mut init_opt,
                        )? {
                            return Ok(NamedAttach::Created(existing));
                        }
                        drop(existing);
                        generation = generation.max(owner_gen.wrapping_add(1));
                        if start.elapsed() >= deadline {
                            return Err(ShmError::InitTimeout);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(1));
                        continue;
                    }
                    if state == SHM_INIT_PENDING || state == SHM_INIT_REAPING {
                        drop(existing);
                        if start.elapsed() >= deadline {
                            return Err(ShmError::InitTimeout);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(1));
                        continue;
                    }
                    if state != SHM_INIT_READY {
                        drop(existing);
                        return Err(ShmError::InvalidSize);
                    }
                    owner_page.active_peers.fetch_add(1, Ordering::SeqCst);
                    if owner_page.header.init_state.load(Ordering::SeqCst) != SHM_INIT_READY {
                        owner_page.active_peers.fetch_sub(1, Ordering::SeqCst);
                        drop(existing);
                        if start.elapsed() >= deadline {
                            return Err(ShmError::InitTimeout);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(1));
                        continue;
                    }
                    existing.owner_header_offset = Some(trailer_off);
                    existing.counted_peer = true;
                    let Ok(available_user_len) =
                        usize::try_from(owner_page.user_len.load(Ordering::Acquire))
                    else {
                        drop(existing);
                        return Err(ShmError::InvalidSize);
                    };
                    if available_user_len == 0 || available_user_len > trailer_off {
                        drop(existing);
                        return Err(ShmError::InvalidSize);
                    }
                    if available_user_len < req_user_len {
                        drop(existing);
                        return Err(ShmError::InUse { owner_pid: pid });
                    }
                    existing.len = available_user_len;
                    return Ok(NamedAttach::Attached(existing));
                }
            }
        }
    }

    /// Disarm automatic cleanup on drop so a peer process can open the named or overflow region.
    ///
    /// Returns `true` strictly when an armed unlink target transitions to disarmed.
    pub fn disarm_unlink(&self) -> bool {
        let guard = self.unlink_state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref target) = *guard else {
            return false;
        };
        if self.unlink_disarmed.load(Ordering::Acquire) {
            return false;
        }
        self.unlink_disarmed.store(true, Ordering::Release);
        match target {
            WindowsUnlinkTarget::Section { reg_name } => {
                crate::cleanup::unregister_owned(reg_name);
            }
            WindowsUnlinkTarget::TempFile(path) => {
                crate::cleanup::unregister_owned(path);
            }
        }
        true
    }

    /// Re-arm automatic cleanup on drop after a previously disarmed handoff is aborted.
    ///
    /// Returns `true` strictly when a disarmed unlink target transitions back to armed.
    pub fn rearm_unlink(&self) -> bool {
        let guard = self.unlink_state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref target) = *guard else {
            return false;
        };
        if !self.unlink_disarmed.load(Ordering::Acquire) {
            return false;
        }
        self.unlink_disarmed.store(false, Ordering::Release);
        match target {
            WindowsUnlinkTarget::Section { reg_name } => {
                crate::cleanup::register_owned(reg_name);
            }
            WindowsUnlinkTarget::TempFile(path) => {
                crate::cleanup::register_owned(path);
            }
        }
        true
    }

    /// Release the named Windows section handle or delete the temp overflow file immediately
    /// while keeping the virtual-memory mapping valid until [`ShmRegion`] drops.
    pub fn unlink_now(&self) -> bool {
        use windows_sys::Win32::Foundation::CloseHandle;

        let target = {
            let mut guard = self.unlink_state.lock().unwrap_or_else(|e| e.into_inner());
            if self.unlink_disarmed.load(Ordering::Acquire) {
                return false;
            }
            guard.take()
        };
        let Some(target) = target else {
            return false;
        };
        match target {
            WindowsUnlinkTarget::Section { reg_name } => {
                crate::cleanup::unregister_owned(&reg_name);
                let handle = self.handle.swap(std::ptr::null_mut(), Ordering::AcqRel);
                let owns_handle = self.owns_handle.swap(false, Ordering::AcqRel);
                if owns_handle && !handle.is_null() {
                    // SAFETY: `handle` is exclusively owned after swapping `self.handle` to null.
                    return unsafe { CloseHandle(handle) != 0 };
                }
                false
            }
            WindowsUnlinkTarget::TempFile(path) => {
                crate::cleanup::unregister_owned(&path);
                std::fs::remove_file(path).is_ok()
            }
        }
    }

    /// Create a file-backed shared memory region under `%TEMP%\vtb-*` (Windows only).
    pub fn create_file_backed(path: &str, size: usize) -> Result<Self, ShmError> {
        use windows_sys::Win32::Foundation::{CloseHandle, GetLastError};
        use windows_sys::Win32::System::Memory::{
            CreateFileMappingW, FILE_MAP_ALL_ACCESS, MapViewOfFile, PAGE_READWRITE,
        };

        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        if !is_windows_temp_vtb_path(path) {
            return Err(ShmError::InvalidName);
        }
        let size = align_to_page(size)?;
        let _ = std::fs::remove_file(path);
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .share_mode(7)
            .open(path)?;
        if let Err(err) = file.set_len(size as u64) {
            drop(file);
            let _ = std::fs::remove_file(path);
            return Err(err.into());
        }
        let size_u64 = size as u64;
        // SAFETY: `file.as_raw_handle()` is an open read/write file handle truncated to `size` bytes.
        let handle = unsafe {
            CreateFileMappingW(
                file.as_raw_handle(),
                std::ptr::null_mut(),
                PAGE_READWRITE,
                (size_u64 >> 32) as u32,
                (size_u64 & 0xFFFF_FFFF) as u32,
                std::ptr::null(),
            )
        };
        if handle.is_null() {
            // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
            let err = io::Error::from_raw_os_error(unsafe { GetLastError() } as i32);
            drop(file);
            let _ = std::fs::remove_file(path);
            return Err(err.into());
        }
        // SAFETY: `handle` is a valid non-null file-mapping object sized to `size` bytes.
        let view = unsafe { MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, size) };
        let ptr = view.Value.cast::<u8>();
        if ptr.is_null() {
            // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
            let err = io::Error::from_raw_os_error(unsafe { GetLastError() } as i32);
            // SAFETY: `handle` was created above and must be closed on map failure.
            unsafe {
                CloseHandle(handle);
            }
            drop(file);
            let _ = std::fs::remove_file(path);
            return Err(err.into());
        }
        drop(file);
        let ptr = NonNull::new(ptr).ok_or(ShmError::MapFailed)?;
        crate::cleanup::register_owned(path);
        Ok(Self {
            ptr,
            len: size,
            map_ptr: ptr,
            map_len: size,
            owner_header_offset: None,
            is_named: true,
            unlink_disarmed: AtomicBool::new(false),
            handle: AtomicPtr::new(handle),
            owns_handle: AtomicBool::new(true),
            owns_mapping: true,
            counted_peer: false,
            unlink_state: Mutex::new(Some(WindowsUnlinkTarget::TempFile(path.to_owned()))),
        })
    }

    /// Create a uniquely named one-shot overflow shared memory region in `%TEMP%\vtb-*` with unlink disarmed.
    pub fn create_overflow_region(prefix: &str, size: usize) -> Result<(String, Self), ShmError> {
        use core::sync::atomic::AtomicU64;
        static OVERFLOW_SEQ: AtomicU64 = AtomicU64::new(0);

        if super::is_force_overflow_eperm() {
            return Err(io::Error::from_raw_os_error(
                windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED as i32,
            )
            .into());
        }
        if prefix.is_empty()
            || prefix.contains('/')
            || prefix.contains('\\')
            || prefix.contains('\0')
        {
            return Err(ShmError::InvalidName);
        }
        let pid = std::process::id();
        let seq = OVERFLOW_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = std::env::temp_dir().join(format!("vtb-{prefix}-{pid:x}-{seq:x}"));
        let tmp_name = tmp_path.to_str().ok_or(ShmError::InvalidName)?.to_owned();
        let region = Self::create_file_backed(&tmp_name, size)?;
        region.disarm_unlink();
        Ok((tmp_name, region))
    }
}

pub(super) fn create_windows_region(size: usize) -> Result<ShmRegion, ShmError> {
    use windows_sys::Win32::Foundation::{CloseHandle, GetLastError, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Memory::{
        CreateFileMappingW, FILE_MAP_ALL_ACCESS, MapViewOfFile, PAGE_READWRITE,
    };

    let size_u64 = size as u64;
    // SAFETY: `CreateFileMappingW` with `INVALID_HANDLE_VALUE` and null name creates an anonymous
    // pagefile-backed section of `size` bytes.
    let handle = unsafe {
        CreateFileMappingW(
            INVALID_HANDLE_VALUE,
            std::ptr::null_mut(),
            PAGE_READWRITE,
            (size_u64 >> 32) as u32,
            (size_u64 & 0xFFFF_FFFF) as u32,
            std::ptr::null(),
        )
    };
    if handle.is_null() {
        // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
        return Err(io::Error::from_raw_os_error(unsafe { GetLastError() } as i32).into());
    }
    // SAFETY: `handle` is a valid non-null file-mapping object sized for `size` bytes.
    let view = unsafe { MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, size) };
    let ptr = view.Value.cast::<u8>();
    if ptr.is_null() {
        // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
        let err = io::Error::from_raw_os_error(unsafe { GetLastError() } as i32);
        // SAFETY: `handle` was created above and must be closed when `MapViewOfFile` fails.
        unsafe {
            CloseHandle(handle);
        }
        return Err(err.into());
    }
    let ptr = NonNull::new(ptr).ok_or(ShmError::MapFailed)?;
    Ok(ShmRegion {
        ptr,
        len: size,
        map_ptr: ptr,
        map_len: size,
        owner_header_offset: None,
        is_named: false,
        unlink_disarmed: AtomicBool::new(false),
        handle: AtomicPtr::new(handle),
        owns_handle: AtomicBool::new(true),
        owns_mapping: true,
        counted_peer: false,
        unlink_state: Mutex::new(None),
    })
}

/// # Safety
/// Caller must ensure `handle` is a valid Windows file-mapping handle backed by at least `size` bytes.
pub(super) unsafe fn map_windows_region(
    handle: RawHandle,
    size: usize,
) -> Result<ShmRegion, ShmError> {
    use windows_sys::Win32::Foundation::GetLastError;
    use windows_sys::Win32::System::Memory::{FILE_MAP_ALL_ACCESS, MapViewOfFile};

    // SAFETY: Caller guarantees `handle` is a valid mapping handle of at least `size` bytes.
    let view = unsafe { MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, size) };
    let ptr = view.Value.cast::<u8>();
    if ptr.is_null() {
        // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
        return Err(io::Error::from_raw_os_error(unsafe { GetLastError() } as i32).into());
    }
    let ptr = NonNull::new(ptr).ok_or(ShmError::MapFailed)?;
    Ok(ShmRegion {
        ptr,
        len: size,
        map_ptr: ptr,
        map_len: size,
        owner_header_offset: None,
        is_named: false,
        unlink_disarmed: AtomicBool::new(false),
        handle: AtomicPtr::new(handle),
        owns_handle: AtomicBool::new(true),
        owns_mapping: true,
        counted_peer: false,
        unlink_state: Mutex::new(None),
    })
}

pub(crate) fn is_pid_alive(pid: u32) -> bool {
    use windows_sys::Win32::Foundation::{
        CloseHandle, ERROR_ACCESS_DENIED, GetLastError, WAIT_TIMEOUT,
    };
    use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, WaitForSingleObject,
    };

    const STILL_ACTIVE: u32 = 259;

    if pid == 0 {
        return false;
    }
    // SAFETY: `OpenProcess` takes only primitive scalar arguments and returns a handle or null.
    let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid) };
    if handle.is_null() {
        // SAFETY: `GetLastError` reads the calling thread's last-error TLS value.
        return unsafe { GetLastError() == ERROR_ACCESS_DENIED };
    }
    let mut exit_code: u32 = 0;
    // SAFETY: `handle` is an open process handle and `exit_code` is a valid writable `u32`.
    let exit_ok = unsafe { GetExitCodeProcess(handle, &mut exit_code) };
    // SAFETY: `handle` is an open process handle with `SYNCHRONIZE` access.
    let wait_rc = unsafe { WaitForSingleObject(handle, 0) };
    // SAFETY: `handle` was opened above and is closed exactly once here.
    unsafe {
        CloseHandle(handle);
    }
    exit_ok != 0 && exit_code == STILL_ACTIVE && wait_rc == WAIT_TIMEOUT
}

/// Read the owner PID from an existing named segment's trailer without mutating or attaching it.
pub fn probe_owner_pid(name: &str) -> Option<u32> {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Memory::{FILE_MAP_READ, OpenFileMappingW};

    let (_local_name, wide) = normalize_windows_shm_name(name).ok()?;
    let page = os_page_size().ok()?;
    // SAFETY: `wide` is a NUL-terminated UTF-16 `Local\...` object name.
    let handle = unsafe { OpenFileMappingW(FILE_MAP_READ, 0, wide.as_ptr()) };
    if handle.is_null() {
        return None;
    }
    // SAFETY: `handle` is a valid read-accessible section handle opened above.
    let view = unsafe { WinReadOnlyView::map(handle) };
    let pid = match view {
        Ok(view) => {
            let file_len = view.len();
            if file_len >= page * 2 && file_len.is_multiple_of(page) {
                let trailer_off = file_len - page;
                // SAFETY: `trailer_off` is page-aligned within `0..file_len`.
                unsafe {
                    let p = &*(view.as_ptr().add(trailer_off) as *const ShmOwnerPage);
                    if p.magic.load(Ordering::Acquire) == SHM_OWNER_MAGIC {
                        let v = p.header.owner_pid.load(Ordering::Acquire);
                        if v == 0 { None } else { Some(v) }
                    } else {
                        None
                    }
                }
            } else {
                None
            }
        }
        Err(_) => None,
    };
    // SAFETY: `handle` was opened above and is closed once after `view` drops.
    unsafe {
        CloseHandle(handle);
    }
    pid
}

pub(crate) fn normalize_windows_shm_name(name: &str) -> Result<(String, Vec<u16>), ShmError> {
    let Some(rest) = name.strip_prefix('/') else {
        return Err(ShmError::InvalidName);
    };
    if rest.is_empty()
        || rest.contains('/')
        || rest.contains('\\')
        || rest.contains('\0')
        || name.len() > SHM_NAME_MAX_LEN
    {
        return Err(ShmError::InvalidName);
    }
    let local_name = format!("Local\\{rest}");
    let wide: Vec<u16> = local_name.encode_utf16().chain(Some(0)).collect();
    Ok((local_name, wide))
}

/// Return `true` when `name` refers to a `vtb-*` file directly inside the OS temporary directory.
pub fn is_windows_temp_vtb_path(name: &str) -> bool {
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
    let Some(parent) = path.parent() else {
        return false;
    };
    let temp_dir = std::env::temp_dir();
    let normalize_dir = |dir: &std::path::Path| -> String {
        let resolved = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        let raw = resolved.to_string_lossy();
        let without_verbatim = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
        without_verbatim
            .trim_end_matches(['\\', '/'])
            .replace('/', "\\")
            .to_ascii_lowercase()
    };
    normalize_dir(parent) == normalize_dir(&temp_dir)
}

/// Unlink a named shared memory region or `%TEMP%\vtb-*` overflow mapping (Windows only).
pub fn shm_unlink_named(name: &str) -> Result<(), ShmError> {
    if is_windows_temp_vtb_path(name) {
        std::fs::remove_file(name)?;
        return Ok(());
    }
    let _ = normalize_windows_shm_name(name)?;
    Ok(())
}
