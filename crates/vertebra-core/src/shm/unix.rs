use core::ptr::NonNull;
use std::ffi::CString;
use std::io;
use std::os::fd::RawFd;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use super::{
    INIT_WAIT_TIMEOUT_MS, NamedAttach, PeerAuthPolicy, SHM_INIT_PENDING, SHM_INIT_READY,
    SHM_INIT_REAPING, SHM_NAME_MAX_LEN, SHM_OWNER_MAGIC, ShmBackingKind, ShmError, ShmOwnerPage,
    ShmRegion, align_to_page, dev_shm_has_headroom, os_page_size,
};

enum CreateOrOpenConflict {
    Retry(u64),
    Err(ShmError),
}

enum AttachOrRetry {
    RetryWithGeneration(u64),
    Err(ShmError),
}

fn set_cloexec(fd: RawFd) {
    // SAFETY: `fd` is an open file descriptor owned by the caller; `F_GETFD`/`F_SETFD`
    // only query and update the descriptor's `FD_CLOEXEC` flag.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFD);
        if flags >= 0 && (flags & libc::FD_CLOEXEC) == 0 {
            let _ = libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
        }
    }
}

pub(crate) fn validate_stat_with_policy(
    st: &libc::stat,
    is_file_backed: bool,
    local_uid: u32,
    policy: &PeerAuthPolicy,
) -> Result<(), ShmError> {
    let fmt = st.st_mode & libc::S_IFMT;
    #[cfg(target_os = "linux")]
    let valid_type = {
        let _ = is_file_backed;
        fmt == libc::S_IFREG
    };
    #[cfg(not(target_os = "linux"))]
    let valid_type = if is_file_backed {
        fmt == libc::S_IFREG
    } else {
        fmt == libc::S_IFREG || fmt == 0
    };
    if !valid_type {
        return Err(io::Error::from_raw_os_error(libc::EACCES).into());
    }
    match policy {
        PeerAuthPolicy::SameUid => {
            if st.st_uid != local_uid {
                return Err(io::Error::from_raw_os_error(libc::EACCES).into());
            }
            Ok(())
        }
        PeerAuthPolicy::AllowGid(gid) => {
            if (st.st_mode & 0o007) != 0 || st.st_gid != *gid {
                return Err(io::Error::from_raw_os_error(libc::EACCES).into());
            }
            Ok(())
        }
        PeerAuthPolicy::AllowUids(uids) => {
            if uids.is_empty() {
                return Err(io::Error::from_raw_os_error(libc::EACCES).into());
            }
            if st.st_uid != local_uid && !uids.contains(&st.st_uid) {
                return Err(io::Error::from_raw_os_error(libc::EACCES).into());
            }
            Ok(())
        }
    }
}

/// Apply group ownership and `0o660` permissions for `PeerAuthPolicy::AllowGid`.
///
/// Runs `fstat` unconditionally after `shm_open`, updates group ownership via `fchown` first when
/// `st_gid != gid`, applies `fchmod(fd, 0o660)`, and always runs a final `fstat` failing closed
/// with `EACCES` unless group read/write is set, world bits are zero, and `st_gid == gid`.
/// On macOS/XNU, `fchown`/`fchmod` on POSIX `shm_open` descriptors can return `EINVAL` or
/// `ENOTSUP`; those errors are tolerated while the final `fstat` enforces the invariant fail-closed.
fn apply_allow_gid_fd_permissions(fd: RawFd, gid: u32) -> Result<(), ShmError> {
    // SAFETY: Zeroed `libc::stat` is plain-old-data valid for `fstat` on open `fd`.
    let mut st: libc::stat = unsafe { core::mem::zeroed() };
    // SAFETY: `fd` is an open SHM descriptor exclusively owned by the caller.
    if unsafe { libc::fstat(fd, &mut st) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    if st.st_gid != gid {
        // SAFETY: `fd` is open; `libc::uid_t::MAX` (`-1`) leaves the owner UID unchanged.
        if unsafe { libc::fchown(fd, libc::uid_t::MAX, gid) } != 0 {
            let err = io::Error::last_os_error();
            #[allow(
                unreachable_patterns,
                reason = "ENOTSUP and EOPNOTSUPP share the same value on Linux but differ on other Unix targets"
            )]
            if !matches!(
                err.raw_os_error(),
                Some(libc::EINVAL | libc::ENOTSUP | libc::EOPNOTSUPP)
            ) {
                return Err(err.into());
            }
        }
    }
    // SAFETY: `fd` is an open SHM descriptor exclusively owned by the caller.
    if unsafe { libc::fchmod(fd, 0o660) } != 0 {
        let err = io::Error::last_os_error();
        #[allow(
            unreachable_patterns,
            reason = "ENOTSUP and EOPNOTSUPP share the same value on Linux but differ on other Unix targets"
        )]
        if !matches!(
            err.raw_os_error(),
            Some(libc::EINVAL | libc::ENOTSUP | libc::EOPNOTSUPP)
        ) {
            return Err(err.into());
        }
    }
    // SAFETY: Zeroed `libc::stat` is plain-old-data valid for `fstat` on open `fd`.
    let mut final_st: libc::stat = unsafe { core::mem::zeroed() };
    // SAFETY: `fd` is open and `final_st` is initialized.
    if unsafe { libc::fstat(fd, &mut final_st) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    if (final_st.st_mode & 0o007) != 0
        || (final_st.st_mode & 0o060) != 0o060
        || final_st.st_gid != gid
    {
        return Err(io::Error::from_raw_os_error(libc::EACCES).into());
    }
    Ok(())
}

fn random_nonce_u64() -> u64 {
    let mut bytes = [0u8; 8];
    if getrandom::fill(&mut bytes).is_ok() {
        u64::from_le_bytes(bytes)
    } else {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        nanos ^ ((std::process::id() as u64) << 32)
    }
}

impl ShmRegion {
    /// Open an existing named region (Unix only) under strict [`PeerAuthPolicy::SameUid`].
    pub fn open_named(name: &str, size: usize) -> Result<Self, ShmError> {
        Self::open_named_with_policy(name, size, &PeerAuthPolicy::SameUid)
    }

    /// Open an existing named region (Unix only) enforcing `policy` on `fstat` ownership and mode.
    pub fn open_named_with_policy(
        name: &str,
        size: usize,
        policy: &PeerAuthPolicy,
    ) -> Result<Self, ShmError> {
        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        Self::open_named_impl(name, Some(size), policy)
    }

    /// Open an existing named region and map its full usable length in a single `open` + `fstat`
    /// + `mmap` sequence (Unix only) under strict [`PeerAuthPolicy::SameUid`].
    pub fn open_named_full(name: &str) -> Result<Self, ShmError> {
        Self::open_named_full_with_policy(name, &PeerAuthPolicy::SameUid)
    }

    /// Open an existing named region and map its full usable length while enforcing `policy`.
    pub fn open_named_full_with_policy(
        name: &str,
        policy: &PeerAuthPolicy,
    ) -> Result<Self, ShmError> {
        Self::open_named_impl(name, None, policy)
    }

    fn open_named_impl(
        name: &str,
        min_size: Option<usize>,
        policy: &PeerAuthPolicy,
    ) -> Result<Self, ShmError> {
        validate_name(name)?;
        if matches!(policy, PeerAuthPolicy::AllowUids(uids) if uids.is_empty()) {
            return Err(io::Error::from_raw_os_error(libc::EACCES).into());
        }
        let req_user_len = match min_size {
            Some(size) => Some(align_to_page(size)?),
            None => None,
        };
        let page = os_page_size()?;
        let cname = CString::new(name)?;
        let is_file_backed = name.starts_with("/tmp/vtb-");
        let start = std::time::Instant::now();
        let deadline = std::time::Duration::from_millis(INIT_WAIT_TIMEOUT_MS);
        // SAFETY: `geteuid` has no preconditions and always succeeds on Unix.
        let local_uid = unsafe { libc::geteuid() };

        loop {
            let fd = if is_file_backed {
                // SAFETY: `cname` is a validated NUL-terminated `/tmp/vtb-*` path `CString`.
                unsafe {
                    libc::open(
                        cname.as_ptr(),
                        libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                        0o600,
                    )
                }
            } else {
                // SAFETY: `cname` is a validated NUL-terminated POSIX SHM name `CString`.
                let fd = unsafe { libc::shm_open(cname.as_ptr(), libc::O_RDWR, 0o600) };
                if fd >= 0 {
                    set_cloexec(fd);
                }
                fd
            };
            if fd < 0 {
                return Err(io::Error::last_os_error().into());
            }

            // SAFETY: `libc::stat` is plain-old-data valid when zero-initialized, and `fd` is owned here.
            let file_len = unsafe {
                let mut st: libc::stat = core::mem::zeroed();
                if libc::fstat(fd, &mut st) != 0 {
                    let err = io::Error::last_os_error();
                    libc::close(fd);
                    return Err(err.into());
                }
                if let Err(err) = validate_stat_with_policy(&st, is_file_backed, local_uid, policy)
                {
                    libc::close(fd);
                    return Err(err);
                }
                if st.st_size < 0 {
                    libc::close(fd);
                    return Err(ShmError::InvalidSize);
                }
                st.st_size as usize
            };

            if file_len == 0 {
                // SAFETY: `fd` was opened above and is not yet owned by a `ShmRegion`.
                unsafe {
                    libc::close(fd);
                }
                if start.elapsed() >= deadline {
                    return Err(ShmError::InitTimeout);
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }

            if let Some(min_len) = req_user_len
                && file_len < min_len
            {
                // SAFETY: `fd` was opened above and is closed on size validation failure.
                unsafe {
                    libc::close(fd);
                }
                return Err(ShmError::InvalidSize);
            }

            let has_trailer_shape =
                !is_file_backed && file_len >= page * 2 && file_len.is_multiple_of(page);
            let map_len = if has_trailer_shape {
                file_len
            } else {
                req_user_len.unwrap_or(file_len)
            };

            // SAFETY: `fd` is an open shared-memory descriptor backed by at least `map_len` bytes.
            let mut region = match unsafe { map_fd_region(fd, map_len) } {
                Ok(region) => region,
                Err(err) => {
                    // SAFETY: `fd` was opened above and is closed on map failure.
                    unsafe {
                        libc::close(fd);
                    }
                    return Err(err);
                }
            };

            if has_trailer_shape {
                let trailer_off = file_len - page;
                // SAFETY: `trailer_off` is page-aligned within `0..map_len` with at least one full page.
                let owner_page =
                    unsafe { &*(region.ptr.as_ptr().add(trailer_off) as *const ShmOwnerPage) };
                if owner_page.magic.load(Ordering::Acquire) == SHM_OWNER_MAGIC {
                    let state = owner_page.header.init_state.load(Ordering::Acquire);
                    if state == SHM_INIT_PENDING || state == SHM_INIT_REAPING {
                        let pid = owner_page.header.owner_pid.load(Ordering::Acquire);
                        if state == SHM_INIT_PENDING && pid != 0 && !is_pid_alive(pid) {
                            drop(region);
                            return Err(io::Error::from_raw_os_error(libc::ENOENT).into());
                        }
                        drop(region);
                        if start.elapsed() >= deadline {
                            return Err(ShmError::InitTimeout);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(1));
                        continue;
                    }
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
                    if let Some(min_len) = req_user_len {
                        if available_user_len < min_len {
                            let pid = owner_page.header.owner_pid.load(Ordering::Acquire);
                            drop(region);
                            if pid != 0 && is_pid_alive(pid) {
                                return Err(ShmError::InUse { owner_pid: pid });
                            }
                            return Err(ShmError::InvalidSize);
                        }
                        region.len = min_len;
                    } else {
                        region.len = available_user_len;
                    }
                    region.owner_header_offset = Some(trailer_off);
                } else {
                    drop(region);
                    #[cfg(test)]
                    super::notify_magic_wait_hook();
                    if start.elapsed() >= deadline {
                        return Err(ShmError::InitTimeout);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                    continue;
                }
            }
            region.is_named = true;
            return Ok(region);
        }
    }

    /// Create a named shared-memory region on Unix, running `init` before publishing readiness.
    pub(crate) fn create_named_with(
        name: &str,
        size: usize,
        init: impl FnOnce(&mut ShmRegion) -> Result<(), ShmError>,
    ) -> Result<Self, ShmError> {
        Self::create_named_with_policy_and_init(name, size, &PeerAuthPolicy::SameUid, init)
    }

    fn create_named_with_policy_and_init(
        name: &str,
        size: usize,
        policy: &PeerAuthPolicy,
        init: impl FnOnce(&mut ShmRegion) -> Result<(), ShmError>,
    ) -> Result<Self, ShmError> {
        if matches!(policy, PeerAuthPolicy::AllowUids(_)) {
            return Err(ShmError::UnsupportedPolicy(
                "AllowUids requires SCM_RIGHTS FD transfer rather than named SHM",
            ));
        }
        let mut init_opt = Some(init);
        let mut min_generation = 1u64;
        for _ in 0..8 {
            match Self::try_create_named_with_gen(name, size, min_generation, policy, &mut init_opt)
            {
                Ok(region) => return Ok(region),
                Err(CreateOrOpenConflict::Retry(next_gen)) => {
                    min_generation = next_gen;
                }
                Err(CreateOrOpenConflict::Err(err)) => return Err(err),
            }
        }
        Err(ShmError::InitTimeout)
    }

    /// Create a named shared-memory region on Unix under strict [`PeerAuthPolicy::SameUid`].
    pub fn create_named(name: &str, size: usize) -> Result<Self, ShmError> {
        Self::create_named_with_policy(name, size, &PeerAuthPolicy::SameUid)
    }

    /// Create a named shared-memory region on Unix enforcing `policy`.
    ///
    /// - [`PeerAuthPolicy::SameUid`] creates the segment with mode `0o600`.
    /// - [`PeerAuthPolicy::AllowGid`] creates the segment with mode `0o660`, applies `fchmod` to
    ///   neutralize restrictive `umask`, and updates group ownership when needed. On macOS/XNU,
    ///   where `fchmod`/`fchown` on POSIX `shm_open` descriptors may return `EINVAL`/`ENOTSUP`,
    ///   actual mode and group are verified fail-closed via `fstat` (callers must ensure process
    ///   `umask` permits `0o060`).
    /// - [`PeerAuthPolicy::AllowUids`] fails closed with [`ShmError::UnsupportedPolicy`] so
    ///   named `/dev/shm` entries are never created world-writable (`0o666`); cross-UID SHM uses
    ///   `SCM_RIGHTS` FD transfer instead.
    pub fn create_named_with_policy(
        name: &str,
        size: usize,
        policy: &PeerAuthPolicy,
    ) -> Result<Self, ShmError> {
        Self::create_named_with_policy_and_init(name, size, policy, |_| Ok(()))
    }

    /// Atomically open an existing initialized named segment or create and initialize it once.
    pub fn open_or_create_named(
        name: &str,
        size: usize,
        init: impl FnOnce(&mut ShmRegion) -> Result<(), ShmError>,
    ) -> Result<NamedAttach, ShmError> {
        if size == 0 {
            return Err(ShmError::InvalidSize);
        }
        validate_shm_name(name)?;
        let req_user_len = align_to_page(size)?;
        let page = os_page_size()?;
        let cname = CString::new(name)?;
        let start = std::time::Instant::now();
        let deadline = std::time::Duration::from_millis(INIT_WAIT_TIMEOUT_MS);
        let mut next_generation = 1u64;
        let mut init_opt = Some(init);

        loop {
            match Self::try_create_exclusive(
                &cname,
                req_user_len,
                page,
                next_generation,
                &PeerAuthPolicy::SameUid,
            ) {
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
                Err(ShmError::Sys(ref err)) if err.raw_os_error() == Some(libc::EEXIST) => {}
                Err(err) => return Err(err),
            }

            match Self::try_attach_existing_or_reap(&cname, req_user_len, page, start, deadline) {
                Ok(Some(region)) => return Ok(NamedAttach::Attached(region)),
                Ok(None) => {
                    if start.elapsed() >= deadline {
                        return Err(ShmError::InitTimeout);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                Err(AttachOrRetry::RetryWithGeneration(owner_gen)) => {
                    next_generation = next_generation.max(owner_gen);
                    if start.elapsed() >= deadline {
                        return Err(ShmError::InitTimeout);
                    }
                }
                Err(AttachOrRetry::Err(err)) => return Err(err),
            }
        }
    }

    fn try_create_named_with_gen<F>(
        name: &str,
        size: usize,
        generation: u64,
        policy: &PeerAuthPolicy,
        init_opt: &mut Option<F>,
    ) -> Result<Self, CreateOrOpenConflict>
    where
        F: FnOnce(&mut ShmRegion) -> Result<(), ShmError>,
    {
        if size == 0 {
            return Err(CreateOrOpenConflict::Err(ShmError::InvalidSize));
        }
        validate_shm_name(name).map_err(CreateOrOpenConflict::Err)?;
        let user_len = align_to_page(size).map_err(CreateOrOpenConflict::Err)?;
        let page = os_page_size().map_err(CreateOrOpenConflict::Err)?;
        let cname = CString::new(name).map_err(|e| CreateOrOpenConflict::Err(e.into()))?;

        match Self::try_create_exclusive(&cname, user_len, page, generation, policy) {
            Ok(mut region) => {
                if let Some(init_fn) = init_opt.take()
                    && let Err(err) = init_fn(&mut region)
                {
                    region.reset_owner_on_init_failure();
                    return Err(CreateOrOpenConflict::Err(err));
                }
                region.mark_owner_ready();
                crate::cleanup::register_owned(name);
                return Ok(region);
            }
            Err(ShmError::Sys(ref err)) if err.raw_os_error() == Some(libc::EEXIST) => {}
            Err(err) => return Err(CreateOrOpenConflict::Err(err)),
        }

        let start = std::time::Instant::now();
        let deadline = std::time::Duration::from_millis(INIT_WAIT_TIMEOUT_MS);
        let probe = Self::inspect_existing_for_create(&cname, page, start, deadline, policy)?;
        Err(CreateOrOpenConflict::Retry(probe))
    }

    fn try_create_exclusive(
        cname: &CString,
        user_len: usize,
        page: usize,
        generation: u64,
        policy: &PeerAuthPolicy,
    ) -> Result<Self, ShmError> {
        let mode: libc::mode_t = match policy {
            PeerAuthPolicy::SameUid => 0o600,
            PeerAuthPolicy::AllowGid(_) => 0o660,
            PeerAuthPolicy::AllowUids(_) => {
                return Err(ShmError::UnsupportedPolicy(
                    "AllowUids requires SCM_RIGHTS FD transfer rather than named SHM",
                ));
            }
        };
        let total_len = user_len.checked_add(page).ok_or(ShmError::InvalidSize)?;
        // SAFETY: `cname` is a valid NUL-terminated `CString` and `O_CREAT | O_EXCL` creates atomically.
        let fd = unsafe {
            libc::shm_open(
                cname.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                mode as libc::c_uint,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error().into());
        }
        set_cloexec(fd);
        if let PeerAuthPolicy::AllowGid(gid) = *policy
            && let Err(err) = apply_allow_gid_fd_permissions(fd, gid)
        {
            // SAFETY: `fd` and `cname` were just created above and must be cleaned up on failure.
            unsafe {
                libc::close(fd);
                let _ = libc::shm_unlink(cname.as_ptr());
            }
            return Err(err);
        }
        // SAFETY: `fd` is exclusively owned here and truncated before mapping.
        unsafe {
            if libc::ftruncate(fd, total_len as libc::off_t) != 0 {
                let err = io::Error::last_os_error();
                libc::close(fd);
                let _ = libc::shm_unlink(cname.as_ptr());
                return Err(err.into());
            }
        }
        // SAFETY: `fd` has length `total_len` bytes.
        let mut region = match unsafe { map_fd_region(fd, total_len) } {
            Ok(region) => region,
            Err(err) => {
                // SAFETY: clean up descriptor and name after mmap failure.
                unsafe {
                    libc::close(fd);
                    let _ = libc::shm_unlink(cname.as_ptr());
                }
                return Err(err);
            }
        };
        let trailer_off = user_len;
        // SAFETY: `trailer_off` points to page-aligned trailer within `0..total_len`.
        let owner_page = unsafe { &*(region.ptr.as_ptr().add(trailer_off) as *const ShmOwnerPage) };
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

        region.len = user_len;
        region.owner_header_offset = Some(trailer_off);
        region.is_named = true;
        region.owns_handle = true;
        region.owns_mapping = true;
        *region.unlink_name.get_mut().expect("unlink_name mutex") = Some(cname.clone());
        Ok(region)
    }

    fn inspect_existing_for_create(
        cname: &CString,
        page: usize,
        start: std::time::Instant,
        deadline: std::time::Duration,
        policy: &PeerAuthPolicy,
    ) -> Result<u64, CreateOrOpenConflict> {
        loop {
            // SAFETY: `cname` is a validated NUL-terminated POSIX SHM name `CString`.
            let fd = unsafe { libc::shm_open(cname.as_ptr(), libc::O_RDWR, 0o600) };
            if fd < 0 {
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::ENOENT) {
                    return Ok(1);
                }
                return Err(CreateOrOpenConflict::Err(err.into()));
            }
            set_cloexec(fd);
            let (file_len, dev, ino) = match stat_fd_with_policy(fd, policy) {
                Ok(info) => info,
                Err(err) => {
                    // SAFETY: `fd` was opened above and is closed on `stat_fd` failure.
                    unsafe {
                        libc::close(fd);
                    }
                    return Err(CreateOrOpenConflict::Err(err));
                }
            };
            if file_len == 0 {
                // SAFETY: `fd` was opened above and is closed before retrying.
                unsafe {
                    libc::close(fd);
                }
                if start.elapsed() >= deadline {
                    return Err(CreateOrOpenConflict::Err(ShmError::InitTimeout));
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }
            if file_len < page * 2 || !file_len.is_multiple_of(page) {
                // SAFETY: `fd` was opened above and is closed on invalid trailer sizing.
                unsafe {
                    libc::close(fd);
                }
                return Err(CreateOrOpenConflict::Err(ShmError::InvalidSize));
            }
            let trailer_off = file_len - page;
            // SAFETY: maps only the single trailer page at page-aligned `trailer_off`.
            let trailer_ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    page,
                    libc::PROT_READ,
                    libc::MAP_SHARED,
                    fd,
                    trailer_off as libc::off_t,
                )
            };
            if trailer_ptr == libc::MAP_FAILED {
                let err = io::Error::last_os_error();
                // SAFETY: `fd` was opened above and is closed after `mmap` failure.
                unsafe {
                    libc::close(fd);
                }
                return Err(CreateOrOpenConflict::Err(err.into()));
            }
            // SAFETY: `trailer_ptr` is a page-aligned mapping of `page` bytes (`>= size_of::<ShmOwnerPage>()`).
            let (magic, state, pid, owner_gen) = unsafe {
                let p = &*(trailer_ptr as *const ShmOwnerPage);
                (
                    p.magic.load(Ordering::Acquire),
                    p.header.init_state.load(Ordering::Acquire),
                    p.header.owner_pid.load(Ordering::Acquire),
                    p.header.owner_generation.load(Ordering::Acquire),
                )
            };
            // SAFETY: `trailer_ptr` was mapped above with length `page`.
            unsafe {
                libc::munmap(trailer_ptr, page);
            }
            if magic != SHM_OWNER_MAGIC || state == SHM_INIT_PENDING || state == SHM_INIT_REAPING {
                if magic == SHM_OWNER_MAGIC
                    && state == SHM_INIT_PENDING
                    && pid != 0
                    && !is_pid_alive(pid)
                {
                    let _ = try_unlink_stale_locked(fd, cname, dev, ino, trailer_off, page, policy);
                    // SAFETY: `fd` is owned by this function and closed on retry.
                    unsafe {
                        libc::close(fd);
                    }
                    return Ok(owner_gen.wrapping_add(1));
                }
                // SAFETY: `fd` is owned by this function and closed before waiting.
                unsafe {
                    libc::close(fd);
                }
                if start.elapsed() >= deadline {
                    if state == SHM_INIT_PENDING && pid != 0 && is_pid_alive(pid) {
                        return Err(CreateOrOpenConflict::Err(ShmError::InUse {
                            owner_pid: pid,
                        }));
                    }
                    return Err(CreateOrOpenConflict::Err(ShmError::InitTimeout));
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }
            if pid != 0 && is_pid_alive(pid) {
                // SAFETY: `fd` is owned by this function and closed before returning `InUse`.
                unsafe {
                    libc::close(fd);
                }
                return Err(CreateOrOpenConflict::Err(ShmError::InUse {
                    owner_pid: pid,
                }));
            }
            let _ = try_unlink_stale_locked(fd, cname, dev, ino, trailer_off, page, policy);
            // SAFETY: `fd` is owned by this function and closed on stale reap.
            unsafe {
                libc::close(fd);
            }
            return Ok(owner_gen.wrapping_add(1));
        }
    }

    fn try_attach_existing_or_reap(
        cname: &CString,
        req_user_len: usize,
        page: usize,
        start: std::time::Instant,
        deadline: std::time::Duration,
    ) -> Result<Option<Self>, AttachOrRetry> {
        // SAFETY: `cname` is a validated NUL-terminated POSIX SHM name `CString`.
        let fd = unsafe { libc::shm_open(cname.as_ptr(), libc::O_RDWR, 0o600) };
        if fd < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ENOENT) {
                return Err(AttachOrRetry::RetryWithGeneration(1));
            }
            return Err(AttachOrRetry::Err(err.into()));
        }
        set_cloexec(fd);
        let (file_len, dev, ino) = match stat_fd(fd) {
            Ok(info) => info,
            Err(err) => {
                // SAFETY: `fd` was opened above and is closed on `stat_fd` failure.
                unsafe {
                    libc::close(fd);
                }
                return Err(AttachOrRetry::Err(err));
            }
        };
        if file_len == 0 {
            // SAFETY: `fd` was opened above and is closed while creator finishes truncating.
            unsafe {
                libc::close(fd);
            }
            return Ok(None);
        }
        if file_len < page * 2 || !file_len.is_multiple_of(page) {
            // SAFETY: `fd` was opened above and is closed on invalid trailer sizing.
            unsafe {
                libc::close(fd);
            }
            return Err(AttachOrRetry::Err(ShmError::InvalidSize));
        }
        // SAFETY: `fd` is an open SHM descriptor verified to be `file_len` bytes long.
        let mut region = match unsafe { map_fd_region(fd, file_len) } {
            Ok(r) => r,
            Err(err) => {
                // SAFETY: `fd` was opened above and is closed on `mmap` failure.
                unsafe {
                    libc::close(fd);
                }
                return Err(AttachOrRetry::Err(err));
            }
        };
        let trailer_off = file_len - page;
        // SAFETY: `trailer_off` is page-aligned within `0..file_len`.
        let owner_page = unsafe { &*(region.ptr.as_ptr().add(trailer_off) as *const ShmOwnerPage) };
        let magic = owner_page.magic.load(Ordering::Acquire);
        if magic != SHM_OWNER_MAGIC {
            drop(region);
            return Ok(None);
        }
        let state = owner_page.header.init_state.load(Ordering::Acquire);
        let pid = owner_page.header.owner_pid.load(Ordering::Acquire);
        let owner_gen = owner_page.header.owner_generation.load(Ordering::Acquire);
        if state == SHM_INIT_PENDING {
            if pid != 0 && !is_pid_alive(pid) {
                let _ = try_unlink_stale_locked(
                    fd,
                    cname,
                    dev,
                    ino,
                    trailer_off,
                    page,
                    &PeerAuthPolicy::SameUid,
                );
                drop(region);
                if start.elapsed() >= deadline {
                    return Err(AttachOrRetry::Err(ShmError::InitTimeout));
                }
                return Err(AttachOrRetry::RetryWithGeneration(
                    owner_gen.wrapping_add(1),
                ));
            }
            drop(region);
            return Ok(None);
        }
        if state == SHM_INIT_REAPING {
            drop(region);
            return Ok(None);
        }
        if state != SHM_INIT_READY {
            drop(region);
            return Err(AttachOrRetry::Err(ShmError::InvalidSize));
        }
        if !is_pid_alive(pid) {
            let _ = try_unlink_stale_locked(
                fd,
                cname,
                dev,
                ino,
                trailer_off,
                page,
                &PeerAuthPolicy::SameUid,
            );
            drop(region);
            if start.elapsed() >= deadline {
                return Err(AttachOrRetry::Err(ShmError::InitTimeout));
            }
            return Err(AttachOrRetry::RetryWithGeneration(
                owner_gen.wrapping_add(1),
            ));
        }
        let Ok(user_len) = usize::try_from(owner_page.user_len.load(Ordering::Acquire)) else {
            drop(region);
            return Err(AttachOrRetry::Err(ShmError::InvalidSize));
        };
        if user_len == 0 || user_len > trailer_off {
            drop(region);
            return Err(AttachOrRetry::Err(ShmError::InvalidSize));
        }
        if user_len < req_user_len {
            drop(region);
            return Err(AttachOrRetry::Err(ShmError::InUse { owner_pid: pid }));
        }
        region.len = user_len;
        region.owner_header_offset = Some(trailer_off);
        region.is_named = true;
        Ok(Some(region))
    }

    /// Disarm automatic `shm_unlink` on drop so a peer process can open the named region.
    ///
    /// Returns `true` strictly when an armed unlink target transitions to disarmed.
    pub fn disarm_unlink(&self) -> bool {
        let guard = self.unlink_name.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref name) = *guard else {
            return false;
        };
        if self.unlink_disarmed.load(Ordering::Acquire) {
            return false;
        }
        self.unlink_disarmed.store(true, Ordering::Release);
        if let Ok(s) = name.to_str() {
            crate::cleanup::unregister_owned(s);
        }
        true
    }

    /// Re-arm automatic `shm_unlink` on drop after a previously disarmed handoff is aborted.
    ///
    /// Returns `true` strictly when a disarmed unlink target transitions back to armed.
    pub fn rearm_unlink(&self) -> bool {
        let guard = self.unlink_name.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref name) = *guard else {
            return false;
        };
        if !self.unlink_disarmed.load(Ordering::Acquire) {
            return false;
        }
        self.unlink_disarmed.store(false, Ordering::Release);
        if let Ok(s) = name.to_str() {
            crate::cleanup::register_owned(s);
        }
        true
    }

    /// Unlink the named POSIX `/dev/shm` segment or `/tmp/vtb-*` backing file immediately
    /// while keeping the virtual-memory mapping valid until [`ShmRegion`] drops.
    pub fn unlink_now(&self) -> bool {
        let name = {
            let mut guard = self.unlink_name.lock().unwrap_or_else(|e| e.into_inner());
            if self.unlink_disarmed.load(Ordering::Acquire) {
                return false;
            }
            guard.take()
        };
        let Some(name) = name else {
            return false;
        };
        if let Ok(s) = name.to_str() {
            crate::cleanup::unregister_owned(s);
        }
        // SAFETY: `name` is a valid NUL-terminated `CString` created during `create_named`
        // or `create_file_backed`.
        let rc = unsafe {
            if name.as_bytes().starts_with(b"/tmp/vtb-") {
                libc::unlink(name.as_ptr())
            } else {
                libc::shm_unlink(name.as_ptr())
            }
        };
        rc == 0
    }

    /// Create a file-backed shared memory region under `/tmp/vtb-*` (Unix only).
    pub fn create_file_backed(path: &str, size: usize) -> Result<Self, ShmError> {
        let Some(rest) = path.strip_prefix("/tmp/vtb-") else {
            return Err(ShmError::InvalidName);
        };
        if rest.is_empty() || rest.contains('/') || rest.contains('\0') || path.len() > 255 {
            return Err(ShmError::InvalidName);
        }
        let size = align_to_page(size)?;
        let cname = CString::new(path)?;
        // SAFETY: `cname` is a valid NUL-terminated `CString` and flags create the file atomically
        // without following symlinks or leaking the descriptor across `exec`.
        let fd = unsafe {
            libc::open(
                cname.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                0o600,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error().into());
        }
        // SAFETY: `fd` is a valid open file descriptor owned by this function.
        unsafe {
            if libc::ftruncate(fd, size as libc::off_t) != 0 {
                let err = io::Error::last_os_error();
                libc::close(fd);
                let _ = libc::unlink(cname.as_ptr());
                return Err(err.into());
            }
        }
        // SAFETY: `fd` has been truncated to `size` bytes.
        let mut region = match unsafe { map_fd_region(fd, size) } {
            Ok(region) => region,
            Err(err) => {
                // SAFETY: `fd` and `cname` are valid and mapping failed, so clean up both.
                unsafe {
                    libc::close(fd);
                    let _ = libc::unlink(cname.as_ptr());
                }
                return Err(err);
            }
        };
        region.is_named = true;
        region.owns_handle = true;
        region.owns_mapping = true;
        *region.unlink_name.get_mut().expect("unlink_name mutex") = Some(cname);
        crate::cleanup::register_owned(path);
        Ok(region)
    }

    /// Create a uniquely named one-shot overflow shared memory region with unlink disarmed.
    ///
    /// Automatically falls back to `/tmp/vtb-*` when `/dev/shm` free space is constrained
    /// (`< size + 8 MiB`) or `VERTEBRA_OVERFLOW_BACKEND=tmp` is set.
    /// The consumer is responsible for calling [`shm_unlink_named`] after opening the region.
    pub fn create_overflow_region(prefix: &str, size: usize) -> Result<(String, Self), ShmError> {
        let backend = std::env::var("VERTEBRA_OVERFLOW_BACKEND").ok();
        Self::create_overflow_region_with_options(
            prefix,
            size,
            backend.as_deref(),
            super::is_force_overflow_eperm(),
        )
    }

    /// Create a uniquely named one-shot overflow shared memory region with explicit backend and
    /// fault-injection controls.
    pub fn create_overflow_region_with_options(
        prefix: &str,
        size: usize,
        backend: Option<&str>,
        force_eperm: bool,
    ) -> Result<(String, Self), ShmError> {
        if force_eperm {
            return Err(io::Error::from_raw_os_error(libc::EPERM).into());
        }
        Self::create_overflow_region_with_backend(prefix, size, backend)
    }

    fn create_overflow_region_with_backend(
        prefix: &str,
        size: usize,
        backend: Option<&str>,
    ) -> Result<(String, Self), ShmError> {
        use core::sync::atomic::AtomicU64;
        static OVERFLOW_SEQ: AtomicU64 = AtomicU64::new(0);

        let pid = std::process::id();
        let seq = OVERFLOW_SEQ.fetch_add(1, Ordering::Relaxed);
        let prefer_tmp = backend.is_some_and(|v| v.trim().eq_ignore_ascii_case("tmp"))
            || !dev_shm_has_headroom(size.saturating_add(8 * 1024 * 1024));

        if !prefer_tmp {
            // Keep POSIX SHM names <= 30 chars for macOS XNU `PSHMNAMLEN` (31 bytes).
            let compact_prefix: String = prefix.chars().take(8).collect();
            for _ in 0..4 {
                let nonce = random_nonce_u64();
                let name = format!("/vtb-{compact_prefix}-{nonce:016x}");
                if let Ok(region) = Self::create_named(&name, size) {
                    region.disarm_unlink();
                    return Ok((name, region));
                }
            }
        }

        for _ in 0..4 {
            let nonce = random_nonce_u64();
            let tmp_name = format!("/tmp/vtb-{prefix}-{pid:x}-{seq:x}-{nonce:016x}");
            match Self::create_file_backed(&tmp_name, size) {
                Ok(region) => {
                    region.disarm_unlink();
                    return Ok((tmp_name, region));
                }
                Err(ShmError::Sys(ref err)) if err.raw_os_error() == Some(libc::EEXIST) => continue,
                Err(err) => return Err(err),
            }
        }
        Err(io::Error::from_raw_os_error(libc::EEXIST).into())
    }
}

fn should_spill_after_shm_err(err: &ShmError) -> bool {
    if err.is_permission_error() {
        return true;
    }
    matches!(
        err,
        ShmError::Sys(io_err) if matches!(io_err.raw_os_error(), Some(libc::ENOSPC | libc::ENOMEM))
    )
}

fn create_unlinked_spill_in_dir(
    dir: &std::path::Path,
    size: usize,
) -> Result<(ShmRegion, ShmBackingKind), ShmError> {
    use core::sync::atomic::AtomicU64;
    static SLAB_SPILL_SEQ: AtomicU64 = AtomicU64::new(0);

    let pid = std::process::id();
    let seq = SLAB_SPILL_SEQ.fetch_add(1, Ordering::Relaxed);
    for _ in 0..8 {
        let nonce = random_nonce_u64();
        let path = dir.join(format!("vtb-slab-{pid:x}-{seq:x}-{nonce:016x}"));
        let Some(path_str) = path.to_str() else {
            return Err(ShmError::InvalidName);
        };
        let cname = CString::new(path_str)?;
        // SAFETY: `cname` is a valid NUL-terminated path `CString`; `O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC`
        // atomically creates an exclusive `0o600` spill file without following symlinks.
        let fd = unsafe {
            libc::open(
                cname.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                0o600,
            )
        };
        if fd < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EEXIST) {
                continue;
            }
            return Err(err.into());
        }
        // SAFETY: `fd` is exclusively owned here and truncated to page-aligned `size` bytes.
        unsafe {
            if libc::ftruncate(fd, size as libc::off_t) != 0 {
                let err = io::Error::last_os_error();
                libc::close(fd);
                let _ = libc::unlink(cname.as_ptr());
                return Err(err.into());
            }
        }
        // SAFETY: `fd` is an open file descriptor truncated to `size` bytes.
        let region = match unsafe { map_fd_region(fd, size) } {
            Ok(region) => region,
            Err(err) => {
                // SAFETY: `fd` and `cname` were created above and must be cleaned up on `mmap` failure.
                unsafe {
                    libc::close(fd);
                    let _ = libc::unlink(cname.as_ptr());
                }
                return Err(err);
            }
        };
        // Immediately unlink the spill file while keeping the open FD and `mmap` alive (`unlink_name = None`).
        // SAFETY: `cname` is a valid NUL-terminated path `CString` pointing to the spill file created above.
        unsafe {
            let _ = libc::unlink(cname.as_ptr());
        }
        return Ok((region, ShmBackingKind::SpillFile));
    }
    Err(io::Error::from_raw_os_error(libc::EEXIST).into())
}

fn create_unlinked_spill_region(size: usize) -> Result<(ShmRegion, ShmBackingKind), ShmError> {
    let primary = std::path::Path::new("/tmp");
    match create_unlinked_spill_in_dir(primary, size) {
        Ok(res) => Ok(res),
        Err(first_err) => {
            let fallback = std::env::temp_dir();
            if fallback != primary {
                create_unlinked_spill_in_dir(&fallback, size).or(Err(first_err))
            } else {
                Err(first_err)
            }
        }
    }
}

pub(super) fn create_anonymous_or_spill_with_headroom(
    size: usize,
    has_headroom: bool,
) -> Result<(ShmRegion, ShmBackingKind), ShmError> {
    if has_headroom {
        #[cfg(target_os = "linux")]
        if let Ok(region) = create_memfd_region(size) {
            return Ok((region, ShmBackingKind::Memfd));
        }
        match create_shm_open_region(size) {
            Ok(region) => return Ok((region, ShmBackingKind::PosixShm)),
            Err(err) if should_spill_after_shm_err(&err) => {}
            Err(err) => return Err(err),
        }
    }
    create_unlinked_spill_region(size)
}

#[cfg(target_os = "linux")]
pub(super) fn create_memfd_region(size: usize) -> Result<ShmRegion, ShmError> {
    let name = CString::new("vertebra")?;
    // SAFETY: `name` is a valid NUL-terminated `CString` passed to `SYS_memfd_create`.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_memfd_create,
            name.as_ptr(),
            libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
        )
    } as RawFd;
    if fd < 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: `fd` is a newly created owned memfd truncated to page-aligned `size` before sealing and mapping.
    unsafe {
        if libc::ftruncate(fd, size as libc::off_t) != 0 {
            let err = io::Error::last_os_error();
            libc::close(fd);
            return Err(err.into());
        }
        let seals = libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
        let _ = libc::fcntl(fd, libc::F_ADD_SEALS, seals);
        match map_fd_region(fd, size) {
            Ok(region) => Ok(region),
            Err(err) => {
                libc::close(fd);
                Err(err)
            }
        }
    }
}

pub(super) fn create_shm_open_region(size: usize) -> Result<ShmRegion, ShmError> {
    use core::sync::atomic::AtomicU64;
    static SHM_COUNTER: AtomicU64 = AtomicU64::new(0);

    let mut attempt = 0u32;
    let pid = std::process::id();
    let seq = SHM_COUNTER.fetch_add(1, Ordering::Relaxed);
    loop {
        // macOS XNU limits POSIX shared memory names (PSHMNAMLEN) to 31 bytes
        // including the leading slash. Keep the generated name compact with a random nonce.
        let nonce = random_nonce_u64() as u32;
        let name = format!("/vtb-{pid:x}-{seq:x}-{nonce:08x}");
        let name = if name.len() > 30 {
            format!("/vtb-{nonce:08x}-{attempt:x}")
        } else {
            name
        };
        let cname = CString::new(name)?;
        // SAFETY: `cname` is a valid NUL-terminated `CString` and `O_CREAT | O_EXCL` creates atomically.
        let fd = unsafe {
            libc::shm_open(
                cname.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                0o600,
            )
        };
        if fd >= 0 {
            set_cloexec(fd);
            // SAFETY: `fd` is exclusively owned, truncated to page-aligned `size`, mapped, and
            // unlinked from `/dev/shm` so only the anonymous FD mapping remains.
            unsafe {
                if libc::ftruncate(fd, size as libc::off_t) != 0 {
                    let err = io::Error::last_os_error();
                    libc::close(fd);
                    let _ = libc::shm_unlink(cname.as_ptr());
                    return Err(err.into());
                }
                match map_fd_region(fd, size) {
                    Ok(region) => {
                        let _ = libc::shm_unlink(cname.as_ptr());
                        return Ok(region);
                    }
                    Err(err) => {
                        libc::close(fd);
                        let _ = libc::shm_unlink(cname.as_ptr());
                        return Err(err);
                    }
                }
            }
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EEXIST) {
            attempt += 1;
            continue;
        }
        return Err(err.into());
    }
}

/// # Safety
/// Caller must ensure `fd` is a valid open file descriptor backed by at least `size` bytes.
pub(super) unsafe fn map_fd_region(fd: RawFd, size: usize) -> Result<ShmRegion, ShmError> {
    // SAFETY: Caller guarantees `fd` is open and at least `size` bytes; `mmap` checks errors
    // and `NonNull::new` rejects null pointers.
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd,
            0,
        )
    };
    if ptr == libc::MAP_FAILED {
        return Err(io::Error::last_os_error().into());
    }
    let ptr = NonNull::new(ptr.cast::<u8>()).ok_or(ShmError::MapFailed)?;
    Ok(ShmRegion {
        ptr,
        len: size,
        map_ptr: ptr,
        map_len: size,
        owner_header_offset: None,
        is_named: false,
        unlink_disarmed: AtomicBool::new(false),
        handle: fd,
        owns_handle: true,
        owns_mapping: true,
        unlink_name: Mutex::new(None),
    })
}

pub(crate) fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let Ok(raw_pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    // SAFETY: `kill(pid, 0)` performs a non-destructive liveness probe without sending a signal.
    let rc = unsafe { libc::kill(raw_pid, 0) };
    if rc == 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn stat_fd_with_policy(
    fd: RawFd,
    policy: &PeerAuthPolicy,
) -> Result<(usize, libc::dev_t, libc::ino_t), ShmError> {
    // SAFETY: `geteuid` has no preconditions and always succeeds on Unix.
    let local_uid = unsafe { libc::geteuid() };
    // SAFETY: zeroed `libc::stat` is valid for `fstat` on an owned `fd`.
    unsafe {
        let mut st: libc::stat = core::mem::zeroed();
        if libc::fstat(fd, &mut st) != 0 {
            return Err(io::Error::last_os_error().into());
        }
        validate_stat_with_policy(&st, false, local_uid, policy)?;
        if st.st_size < 0 {
            return Err(ShmError::InvalidSize);
        }
        Ok((st.st_size as usize, st.st_dev, st.st_ino))
    }
}

fn stat_fd(fd: RawFd) -> Result<(usize, libc::dev_t, libc::ino_t), ShmError> {
    stat_fd_with_policy(fd, &PeerAuthPolicy::SameUid)
}

fn try_unlink_stale_locked(
    fd: RawFd,
    cname: &CString,
    expected_dev: libc::dev_t,
    expected_ino: libc::ino_t,
    trailer_off: usize,
    page: usize,
    policy: &PeerAuthPolicy,
) -> bool {
    let mut fallback_claim: Option<(*mut libc::c_void, u32)> = None;
    // SAFETY: `fd` is an open file descriptor to the candidate stale segment.
    let flocked = if unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        true
    } else {
        let errno = io::Error::last_os_error().raw_os_error();
        #[allow(
            unreachable_patterns,
            reason = "ENOTSUP and EOPNOTSUPP share the same value on Linux but differ on other Unix targets"
        )]
        if !matches!(errno, Some(libc::ENOTSUP) | Some(libc::EOPNOTSUPP)) {
            return false;
        }
        // Fallback for kernels (such as macOS XNU) where `flock` is unsupported on `shm_open` FDs:
        // claim exclusive reap ownership by atomically moving `init_state` to `SHM_INIT_REAPING`.
        // SAFETY: `trailer_off` is page-aligned within `fd`.
        let trailer_ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                page,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd,
                trailer_off as libc::off_t,
            )
        };
        if trailer_ptr == libc::MAP_FAILED {
            return false;
        }
        // SAFETY: `trailer_ptr` maps one page holding `ShmOwnerPage`.
        let prev_state = unsafe {
            let p = &*(trailer_ptr as *const ShmOwnerPage);
            if p.magic.load(Ordering::Acquire) != SHM_OWNER_MAGIC
                || is_pid_alive(p.header.owner_pid.load(Ordering::Acquire))
            {
                None
            } else {
                let state = p.header.init_state.load(Ordering::Acquire);
                if (state == SHM_INIT_PENDING || state == SHM_INIT_READY)
                    && p.header
                        .init_state
                        .compare_exchange(
                            state,
                            SHM_INIT_REAPING,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                {
                    Some(state)
                } else {
                    None
                }
            }
        };
        let Some(prev_state) = prev_state else {
            // SAFETY: `trailer_ptr` was mapped with length `page`.
            unsafe {
                libc::munmap(trailer_ptr, page);
            }
            return false;
        };
        fallback_claim = Some((trailer_ptr, prev_state));
        false
    };
    // SAFETY: `cname` is a validated NUL-terminated SHM name.
    let cur_fd = unsafe { libc::shm_open(cname.as_ptr(), libc::O_RDONLY, 0) };
    let matches_inode = if cur_fd >= 0 {
        set_cloexec(cur_fd);
        let matched = stat_fd_with_policy(cur_fd, policy)
            .is_ok_and(|(_, d, i)| d == expected_dev && i == expected_ino);
        // SAFETY: `cur_fd` was opened above.
        unsafe {
            libc::close(cur_fd);
        }
        matched
    } else {
        false
    };
    let unlinked = if matches_inode {
        // SAFETY: `cname` refers to the verified stale `(dev, ino)` segment.
        unsafe { libc::shm_unlink(cname.as_ptr()) == 0 }
    } else {
        false
    };
    if let Some((trailer_ptr, prev_state)) = fallback_claim {
        if !unlinked {
            // SAFETY: `trailer_ptr` remains mapped and holds `ShmOwnerPage`; restore prior state
            // so future attach/reap attempts do not spin on `SHM_INIT_REAPING`.
            unsafe {
                let p = &*(trailer_ptr as *const ShmOwnerPage);
                let _ = p.header.init_state.compare_exchange(
                    SHM_INIT_REAPING,
                    prev_state,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                );
            }
        }
        // SAFETY: `trailer_ptr` was mapped with length `page`.
        unsafe {
            libc::munmap(trailer_ptr, page);
        }
    }
    if flocked {
        // SAFETY: `fd` holds the exclusive flock acquired above.
        unsafe {
            libc::flock(fd, libc::LOCK_UN);
        }
    }
    unlinked
}

/// Inspect a named segment and unlink it only when its [`super::ShmOwnerHeader`] identifies a dead PID.
pub(crate) fn try_unlink_if_dead_owner(name: &str) -> bool {
    let Ok(()) = validate_shm_name(name) else {
        return false;
    };
    let Ok(page) = os_page_size() else {
        return false;
    };
    let Ok(cname) = CString::new(name) else {
        return false;
    };
    // SAFETY: `cname` is a validated NUL-terminated SHM name.
    let fd = unsafe { libc::shm_open(cname.as_ptr(), libc::O_RDWR, 0o600) };
    if fd < 0 {
        return false;
    }
    set_cloexec(fd);
    let Ok((file_len, dev, ino)) = stat_fd(fd) else {
        // SAFETY: `fd` was opened above.
        unsafe {
            libc::close(fd);
        }
        return false;
    };
    if file_len < page * 2 || !file_len.is_multiple_of(page) {
        // SAFETY: `fd` was opened above.
        unsafe {
            libc::close(fd);
        }
        return false;
    }
    let trailer_off = file_len - page;
    // SAFETY: maps only the page-aligned owner trailer page read-only.
    let trailer_ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            page,
            libc::PROT_READ,
            libc::MAP_SHARED,
            fd,
            trailer_off as libc::off_t,
        )
    };
    if trailer_ptr == libc::MAP_FAILED {
        // SAFETY: `fd` was opened above.
        unsafe {
            libc::close(fd);
        }
        return false;
    }
    // SAFETY: `trailer_ptr` maps one page holding `ShmOwnerPage`.
    let should_reap = unsafe {
        let p = &*(trailer_ptr as *const ShmOwnerPage);
        p.magic.load(Ordering::Acquire) == SHM_OWNER_MAGIC
            && p.header.owner_pid.load(Ordering::Acquire) != 0
            && !is_pid_alive(p.header.owner_pid.load(Ordering::Acquire))
    };
    // SAFETY: `trailer_ptr` was mapped with length `page`.
    unsafe {
        libc::munmap(trailer_ptr, page);
    }
    let reaped = if should_reap {
        try_unlink_stale_locked(
            fd,
            &cname,
            dev,
            ino,
            trailer_off,
            page,
            &PeerAuthPolicy::SameUid,
        )
    } else {
        false
    };
    // SAFETY: `fd` was opened above.
    unsafe {
        libc::close(fd);
    }
    reaped
}

/// Read the owner PID from an existing named segment's trailer without mutating or attaching it.
pub fn probe_owner_pid(name: &str) -> Option<u32> {
    validate_shm_name(name).ok()?;
    let page = os_page_size().ok()?;
    let cname = CString::new(name).ok()?;
    // SAFETY: `cname` is a validated NUL-terminated POSIX SHM name `CString`.
    let fd = unsafe { libc::shm_open(cname.as_ptr(), libc::O_RDONLY, 0) };
    if fd < 0 {
        return None;
    }
    set_cloexec(fd);
    let (file_len, _, _) = match stat_fd(fd) {
        Ok(info) => info,
        Err(_) => {
            // SAFETY: `fd` was opened above and is closed on `stat_fd` failure.
            unsafe {
                libc::close(fd);
            }
            return None;
        }
    };
    if file_len < page * 2 || !file_len.is_multiple_of(page) {
        // SAFETY: `fd` was opened above and is closed on invalid trailer sizing.
        unsafe {
            libc::close(fd);
        }
        return None;
    }
    let trailer_off = file_len - page;
    // SAFETY: `trailer_off` is page-aligned within `file_len`, mapping one trailer page read-only.
    let trailer_ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            page,
            libc::PROT_READ,
            libc::MAP_SHARED,
            fd,
            trailer_off as libc::off_t,
        )
    };
    if trailer_ptr == libc::MAP_FAILED {
        // SAFETY: `fd` was opened above and is closed on `mmap` failure.
        unsafe {
            libc::close(fd);
        }
        return None;
    }
    // SAFETY: `trailer_ptr` maps `page` bytes (`>= size_of::<ShmOwnerPage>()`) aligned to a page boundary.
    let pid = unsafe {
        let p = &*(trailer_ptr as *const ShmOwnerPage);
        if p.magic.load(Ordering::Acquire) == SHM_OWNER_MAGIC {
            let v = p.header.owner_pid.load(Ordering::Acquire);
            if v == 0 { None } else { Some(v) }
        } else {
            None
        }
    };
    // SAFETY: `trailer_ptr` was mapped with length `page`, and `fd` is owned here.
    unsafe {
        libc::munmap(trailer_ptr, page);
        libc::close(fd);
    }
    pid
}

fn validate_shm_name(name: &str) -> Result<(), ShmError> {
    let Some(rest) = name.strip_prefix('/') else {
        return Err(ShmError::InvalidName);
    };
    if rest.is_empty()
        || rest == "."
        || rest == ".."
        || rest.contains('/')
        || rest.contains('\0')
        || name.len() > SHM_NAME_MAX_LEN
    {
        return Err(ShmError::InvalidName);
    }
    Ok(())
}

fn validate_name(name: &str) -> Result<(), ShmError> {
    if let Some(rest) = name.strip_prefix("/tmp/vtb-") {
        if rest.is_empty() || rest.contains('/') || rest.contains('\0') || name.len() > 255 {
            return Err(ShmError::InvalidName);
        }
        return Ok(());
    }
    validate_shm_name(name)
}

/// Unlink a named shared memory region or `/tmp/vtb-*` overflow mapping (Unix only).
///
/// This removes the name from the filesystem so no new processes can open it.
/// Existing mappings remain valid until all processes unmap.
pub fn shm_unlink_named(name: &str) -> Result<(), ShmError> {
    validate_name(name)?;
    let cname = CString::new(name)?;
    let result = if name.starts_with("/tmp/vtb-") {
        // SAFETY: `cname` is a validated NUL-terminated `/tmp/vtb-*` path `CString`.
        unsafe { libc::unlink(cname.as_ptr()) }
    } else {
        // SAFETY: `cname` is a validated NUL-terminated POSIX SHM name `CString`.
        unsafe { libc::shm_unlink(cname.as_ptr()) }
    };
    if result < 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn create_file_backed_rejects_invalid_paths() {
        let too_long = format!("/tmp/vtb-{}", "a".repeat(260));
        for invalid in [
            "/tmp/other-1",
            "/var/tmp/vtb-1",
            "/tmp/vtb-",
            "/tmp/vtb-nested/sub",
            "vtb-relative",
            too_long.as_str(),
        ] {
            assert!(
                matches!(
                    ShmRegion::create_file_backed(invalid, 4096),
                    Err(ShmError::InvalidName)
                ),
                "expected InvalidName for {invalid:?}"
            );
        }
    }

    #[test]
    fn create_file_backed_open_named_and_auto_unlink_on_drop() {
        let unique = super::super::unique_test_shm_name("fb");
        let path = format!("/tmp/vtb-{unique}");

        {
            let mut writer =
                ShmRegion::create_file_backed(&path, 4096).expect("create_file_backed");
            assert!(Path::new(&path).exists());
            let sentinel = b"vertebra-file-backed-shm";
            // SAFETY: `writer` is exclusively owned by this test and no concurrent writers exist.
            unsafe {
                writer.as_mut_slice()[..sentinel.len()].copy_from_slice(sentinel);
            }

            assert!(matches!(
                ShmRegion::open_named(&path, 0),
                Err(ShmError::InvalidSize)
            ));

            let reader = ShmRegion::open_named(&path, 4096).expect("open_named /tmp/vtb-*");
            // SAFETY: `writer` is quiescent while `reader` inspects the mapped bytes.
            let observed = unsafe { &reader.as_slice()[..sentinel.len()] };
            assert_eq!(observed, sentinel);
        }

        assert!(
            !Path::new(&path).exists(),
            "file-backed SHM region must unlink {path} on drop"
        );
    }

    #[test]
    fn create_file_backed_unlink_now_removes_path_while_keeping_mapping() {
        let unique = super::super::unique_test_shm_name("ul");
        let path = format!("/tmp/vtb-{unique}");

        let mut region = ShmRegion::create_file_backed(&path, 4096).expect("create_file_backed");
        assert!(Path::new(&path).exists());
        // SAFETY: `region` is exclusively owned by this test.
        unsafe {
            region.as_mut_slice()[0..4].copy_from_slice(b"live");
        }

        assert!(region.unlink_now(), "first unlink_now must succeed");
        assert!(
            !Path::new(&path).exists(),
            "backing file must be unlinked immediately"
        );
        // SAFETY: `region` mapping remains valid until drop and has no concurrent writers.
        let live = unsafe { &region.as_slice()[0..4] };
        assert_eq!(live, b"live");
        assert!(!region.unlink_now(), "second unlink_now must return false");

        drop(region);
        assert!(!Path::new(&path).exists());
    }

    #[test]
    fn create_overflow_region_tmp_fallback_open_and_unlink() {
        let (path, mut writer) =
            ShmRegion::create_overflow_region_with_backend("ovf", 4096, Some("tmp"))
                .expect("create_overflow_region");
        assert!(
            path.starts_with("/tmp/vtb-ovf-"),
            "expected /tmp/vtb-ovf-* fallback path, got {path}"
        );
        assert!(Path::new(&path).exists());

        let sentinel = b"overflow-tmp-fallback-payload";
        // SAFETY: `writer` is exclusively owned before `reader` opens the file.
        unsafe {
            writer.as_mut_slice()[..sentinel.len()].copy_from_slice(sentinel);
        }

        let reader = ShmRegion::open_named(&path, 4096).expect("open_named overflow");
        // SAFETY: `writer` is quiescent while `reader` inspects the mapped bytes.
        let observed = unsafe { &reader.as_slice()[..sentinel.len()] };
        assert_eq!(observed, sentinel);

        shm_unlink_named(&path).expect("shm_unlink_named /tmp/vtb-*");
        assert!(
            !Path::new(&path).exists(),
            "overflow file {path} must be removed by shm_unlink_named"
        );
        assert!(matches!(shm_unlink_named(&path), Err(ShmError::Sys(_))));

        drop(reader);
        drop(writer);
        assert!(!Path::new(&path).exists());
    }

    #[test]
    fn shm_unlink_named_rejects_invalid_names() {
        for invalid in ["no-leading-slash", "/tmp/other-prefix", "/tmp/vtb-", "/a/b"] {
            assert!(
                matches!(shm_unlink_named(invalid), Err(ShmError::InvalidName)),
                "expected InvalidName for {invalid:?}"
            );
        }
    }

    #[test]
    fn validate_stat_with_policy_matrix() {
        // SAFETY: Zeroed `libc::stat` is plain-old-data suitable for synthetic predicate testing.
        let mut st: libc::stat = unsafe { core::mem::zeroed() };
        st.st_mode = libc::S_IFREG | 0o600;
        st.st_uid = 1000;
        st.st_gid = 2000;

        // SameUid accepts owner, rejects different UID.
        assert!(validate_stat_with_policy(&st, true, 1000, &PeerAuthPolicy::SameUid).is_ok());
        assert!(validate_stat_with_policy(&st, true, 1001, &PeerAuthPolicy::SameUid).is_err());

        // AllowGid accepts matching GID with zero world bits, rejects wrong GID (even for same UID) and world bits.
        st.st_mode = libc::S_IFREG | 0o660;
        assert!(
            validate_stat_with_policy(&st, true, 1001, &PeerAuthPolicy::AllowGid(2000)).is_ok()
        );
        assert!(
            validate_stat_with_policy(&st, true, 1000, &PeerAuthPolicy::AllowGid(2000)).is_ok()
        );
        assert!(
            validate_stat_with_policy(&st, true, 1001, &PeerAuthPolicy::AllowGid(3000)).is_err()
        );
        assert!(
            validate_stat_with_policy(&st, true, 1000, &PeerAuthPolicy::AllowGid(3000)).is_err()
        );
        st.st_mode = libc::S_IFREG | 0o664;
        assert!(
            validate_stat_with_policy(&st, true, 1000, &PeerAuthPolicy::AllowGid(2000)).is_err()
        );

        // AllowUids rejects empty allowlist, accepts allowlisted UID or local UID, rejects others.
        st.st_mode = libc::S_IFREG | 0o600;
        assert!(
            validate_stat_with_policy(&st, true, 1000, &PeerAuthPolicy::AllowUids(vec![])).is_err()
        );
        assert!(
            validate_stat_with_policy(&st, true, 1001, &PeerAuthPolicy::AllowUids(vec![1000]))
                .is_ok()
        );
        assert!(
            validate_stat_with_policy(&st, true, 1001, &PeerAuthPolicy::AllowUids(vec![1002]))
                .is_err()
        );
    }

    #[test]
    fn create_named_with_policy_rejects_allow_uids_and_supports_allow_gid() {
        // SAFETY: `geteuid` and `getegid` have no preconditions and always succeed on Unix.
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };

        let err = ShmRegion::create_named_with_policy(
            "/vtb-pol-nouid",
            4096,
            &PeerAuthPolicy::AllowUids(vec![uid]),
        )
        .unwrap_err();
        assert!(matches!(err, ShmError::UnsupportedPolicy(_)));

        let empty_uid_err = ShmRegion::open_named_with_policy(
            "/vtb-pol-empty",
            4096,
            &PeerAuthPolicy::AllowUids(vec![]),
        )
        .unwrap_err();
        assert!(matches!(
            empty_uid_err,
            ShmError::Sys(ref e) if e.raw_os_error() == Some(libc::EACCES)
        ));

        // File-backed segment verifies wrong-GID and empty-AllowUids rejection even under sandboxes.
        let fb_unique = super::super::unique_test_shm_name("pgfb");
        let fb_path = format!("/tmp/vtb-{fb_unique}");
        let fb_reg = ShmRegion::create_file_backed(&fb_path, 4096).expect("create_file_backed");
        let wrong_gid_fb_err = ShmRegion::open_named_with_policy(
            &fb_path,
            4096,
            &PeerAuthPolicy::AllowGid(gid.wrapping_add(1)),
        )
        .unwrap_err();
        assert!(matches!(
            wrong_gid_fb_err,
            ShmError::Sys(ref e) if e.raw_os_error() == Some(libc::EACCES)
        ));
        drop(fb_reg);

        let seg_name = super::super::unique_test_shm_name("/vtb-pgid");
        let seg_name = if seg_name.len() > 30 {
            seg_name[..30].to_string()
        } else {
            seg_name
        };
        match ShmRegion::create_named_with_policy(&seg_name, 4096, &PeerAuthPolicy::AllowGid(gid)) {
            Ok(mut reg) => {
                let fd = reg.handle().expect("named SHM handle");
                // SAFETY: Zeroed `libc::stat` is plain-old-data valid for `fstat` on open `fd`.
                let mut st: libc::stat = unsafe { core::mem::zeroed() };
                // SAFETY: `fd` is owned by `reg` for the duration of `fstat`.
                assert_eq!(unsafe { libc::fstat(fd, &mut st) }, 0);
                assert_eq!(st.st_mode & 0o777, 0o660);
                assert_eq!(st.st_gid, gid);

                // SAFETY: Exclusively owned before `open_named_with_policy`.
                unsafe {
                    reg.as_mut_slice()[..4].copy_from_slice(b"GID!");
                }
                let opened = ShmRegion::open_named_with_policy(
                    &seg_name,
                    4096,
                    &PeerAuthPolicy::AllowGid(gid),
                )
                .expect("open_named_with_policy AllowGid");
                // SAFETY: `reg` is quiescent while `opened` reads.
                unsafe {
                    assert_eq!(&opened.as_slice()[..4], b"GID!");
                }
                let wrong_gid_err = ShmRegion::open_named_with_policy(
                    &seg_name,
                    4096,
                    &PeerAuthPolicy::AllowGid(gid.wrapping_add(1)),
                )
                .unwrap_err();
                assert!(matches!(
                    wrong_gid_err,
                    ShmError::Sys(ref e) if e.raw_os_error() == Some(libc::EACCES)
                ));
                let empty_uids_open_err = ShmRegion::open_named_with_policy(
                    &seg_name,
                    4096,
                    &PeerAuthPolicy::AllowUids(vec![]),
                )
                .unwrap_err();
                assert!(matches!(
                    empty_uids_open_err,
                    ShmError::Sys(ref e) if e.raw_os_error() == Some(libc::EACCES)
                ));
                drop(opened);
                drop(reg);
            }
            Err(ShmError::Sys(err)) if err.raw_os_error() == Some(libc::EPERM) => {
                // Restricted sandbox disallowing POSIX `shm_open`; never swallow `EACCES`.
            }
            Err(err) => panic!("unexpected create_named_with_policy error: {err:?}"),
        }
    }

    #[test]
    fn create_anonymous_or_spill_supports_headroom_and_unlinked_spill() {
        let (mut spill, kind) =
            ShmRegion::create_anonymous_or_spill_with_headroom(8192, false).expect("spill region");
        assert_eq!(kind, ShmBackingKind::SpillFile);
        assert!(spill.len() >= 8192);
        let fd = spill
            .handle()
            .expect("spill region must retain transferable FD");
        // SAFETY: `spill` is exclusively owned in this test.
        unsafe {
            spill.as_mut_slice()[..8].copy_from_slice(b"SPILLOK!");
        }
        // SAFETY: `fd` is a valid open descriptor owned by `spill`; `F_DUPFD_CLOEXEC` duplicates it.
        let dup_fd = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
        assert!(dup_fd >= 0, "dup spill fd failed");
        let mapped = ShmRegion::from_fd(dup_fd, spill.len()).expect("map duplicated spill fd");
        // SAFETY: `spill` is quiescent while `mapped` verifies shared contents.
        unsafe {
            assert_eq!(&mapped.as_slice()[..8], b"SPILLOK!");
        }
        assert!(
            !spill.unlink_now(),
            "spill region must already be unlinked with unlink_name = None"
        );
        drop(mapped);
        drop(spill);

        let (anon, anon_kind) =
            ShmRegion::create_anonymous_or_spill_with_headroom(4096, true).expect("anon region");
        assert!(anon.len() >= 4096);
        assert!(anon.handle().is_some());
        #[cfg(target_os = "linux")]
        assert!(matches!(
            anon_kind,
            ShmBackingKind::Memfd | ShmBackingKind::PosixShm | ShmBackingKind::SpillFile
        ));
        #[cfg(not(target_os = "linux"))]
        assert!(matches!(
            anon_kind,
            ShmBackingKind::PosixShm | ShmBackingKind::SpillFile
        ));
    }

    #[test]
    fn disarm_unlink_via_shared_arc_prevents_drop_and_unlink_now() {
        let unique = super::super::unique_test_shm_name("disarm");
        let path = format!("/tmp/vtb-{unique}");

        let region = std::sync::Arc::new(
            ShmRegion::create_file_backed(&path, 4096).expect("create_file_backed"),
        );
        assert!(region.is_named());
        assert!(Path::new(&path).exists());

        assert!(
            region.disarm_unlink(),
            "first disarm_unlink must transition armed target to disarmed"
        );
        assert!(
            !region.disarm_unlink(),
            "second disarm_unlink must return false"
        );
        assert!(
            !region.unlink_now(),
            "unlink_now must be a no-op after disarm_unlink"
        );
        assert!(
            region.rearm_unlink(),
            "rearm_unlink must restore armed target"
        );
        assert!(
            !region.rearm_unlink(),
            "second rearm_unlink must return false"
        );
        assert!(
            region.disarm_unlink(),
            "disarm_unlink must succeed again after rearm_unlink"
        );
        drop(region);
        assert!(
            Path::new(&path).exists(),
            "disarmed backing file {path} must survive Drop"
        );
        shm_unlink_named(&path).expect("explicit cleanup");
        assert!(!Path::new(&path).exists());

        let rearm_unique = super::super::unique_test_shm_name("rearm");
        let rearm_path = format!("/tmp/vtb-{rearm_unique}");
        let rearm_region =
            ShmRegion::create_file_backed(&rearm_path, 4096).expect("create_file_backed");
        assert!(rearm_region.disarm_unlink());
        assert!(rearm_region.rearm_unlink());
        drop(rearm_region);
        assert!(
            !Path::new(&rearm_path).exists(),
            "re-armed backing file {rearm_path} must be unlinked on Drop"
        );

        let anon = ShmRegion::create_in_process(4096).expect("create_in_process");
        assert!(!anon.disarm_unlink());
        assert!(!anon.rearm_unlink());
    }

    #[test]
    fn validate_shm_name_rejects_dot_and_dotdot() {
        for invalid in ["/.", "/..", "/"] {
            assert!(
                matches!(shm_unlink_named(invalid), Err(ShmError::InvalidName)),
                "expected InvalidName for {invalid:?}"
            );
            assert!(
                matches!(
                    ShmRegion::open_named_full(invalid),
                    Err(ShmError::InvalidName)
                ),
                "expected InvalidName for open_named_full({invalid:?})"
            );
        }
    }

    #[test]
    fn create_overflow_region_force_eperm_returns_permission_error() {
        let err = ShmRegion::create_overflow_region_with_options("ovf", 4096, Some("tmp"), true)
            .expect_err("forced EPERM must fail");
        assert!(err.is_permission_error());
        assert!(matches!(
            err,
            ShmError::Sys(ref io_err) if io_err.raw_os_error() == Some(libc::EPERM)
        ));
    }
}
