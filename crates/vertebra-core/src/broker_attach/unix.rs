use std::ffi::CString;
use std::io::{ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::{
    ACK_STATUS_OK, ACK_STATUS_REJECTED, AttachError, AttachServerHandle, BrokerAttachClient,
    BrokerAttachServer, HANDSHAKE_MAGIC, HANDSHAKE_VERSION, MAX_SECRET_BYTES, PeerAuthPolicy,
    RedactedSecret, validate_timeout,
};

/// Distinguishes ownership/mode predicates between server-bind and client-attach paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SecurityCheckRole {
    ServerBind,
    ClientAttach,
}

pub(crate) fn current_uid() -> u32 {
    // SAFETY: `geteuid()` has no preconditions and always succeeds on Unix.
    unsafe { libc::geteuid() }
}

pub(crate) fn validate_policy_non_empty(policy: &PeerAuthPolicy) -> Result<(), AttachError> {
    if matches!(policy, PeerAuthPolicy::AllowUids(uids) if uids.is_empty()) {
        return Err(AttachError::AuthFailed("peer UID allowlist is empty"));
    }
    Ok(())
}

pub(crate) fn validate_parent_dir_meta(
    parent: &Path,
    uid: u32,
    gid: u32,
    mode: u32,
    local_uid: u32,
    policy: &PeerAuthPolicy,
    role: SecurityCheckRole,
) -> Result<(), AttachError> {
    validate_policy_non_empty(policy)?;
    let mode = mode & 0o777;
    match policy {
        PeerAuthPolicy::SameUid => {
            if uid != local_uid {
                return Err(AttachError::InsecurePermissions(format!(
                    "socket parent directory {} uid {uid} does not match euid {local_uid}",
                    parent.display()
                )));
            }
            if mode != 0o700 {
                return Err(AttachError::InsecurePermissions(format!(
                    "socket parent directory {} must have mode 0700, found {mode:04o}",
                    parent.display()
                )));
            }
            Ok(())
        }
        PeerAuthPolicy::AllowGid(allowed_gid) => {
            match role {
                SecurityCheckRole::ServerBind => {
                    if uid != local_uid {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket parent directory {} uid {uid} does not match euid {local_uid}",
                            parent.display()
                        )));
                    }
                    if gid != *allowed_gid {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket parent directory {} gid {gid} does not match allowed gid {allowed_gid}",
                            parent.display()
                        )));
                    }
                }
                SecurityCheckRole::ClientAttach => {
                    if uid != local_uid && gid != *allowed_gid {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket parent directory {} uid {uid} / gid {gid} not permitted by AllowGid({allowed_gid})",
                            parent.display()
                        )));
                    }
                }
            }
            if mode != 0o750 {
                return Err(AttachError::InsecurePermissions(format!(
                    "socket parent directory {} must have mode 0750 for AllowGid, found {mode:04o}",
                    parent.display()
                )));
            }
            Ok(())
        }
        PeerAuthPolicy::AllowUids(uids) => {
            match role {
                SecurityCheckRole::ServerBind => {
                    if uid != local_uid {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket parent directory {} uid {uid} does not match euid {local_uid}",
                            parent.display()
                        )));
                    }
                }
                SecurityCheckRole::ClientAttach => {
                    if uid != local_uid && !uids.contains(&uid) {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket parent directory {} uid {uid} not permitted by AllowUids",
                            parent.display()
                        )));
                    }
                }
            }
            if (mode & 0o022) != 0 {
                return Err(AttachError::InsecurePermissions(format!(
                    "socket parent directory {} must not be group- or world-writable under AllowUids, found {mode:04o}",
                    parent.display()
                )));
            }
            Ok(())
        }
    }
}

pub(crate) fn validate_socket_meta(
    socket_path: &Path,
    uid: u32,
    gid: u32,
    mode: u32,
    local_uid: u32,
    policy: &PeerAuthPolicy,
    role: SecurityCheckRole,
) -> Result<(), AttachError> {
    validate_policy_non_empty(policy)?;
    let mode = mode & 0o777;
    match policy {
        PeerAuthPolicy::SameUid => {
            if uid != local_uid {
                return Err(AttachError::InsecurePermissions(format!(
                    "socket {} uid {uid} does not match euid {local_uid}",
                    socket_path.display()
                )));
            }
            if mode != 0o600 {
                return Err(AttachError::InsecurePermissions(format!(
                    "socket {} must have mode 0600, found {mode:04o}",
                    socket_path.display()
                )));
            }
            Ok(())
        }
        PeerAuthPolicy::AllowGid(allowed_gid) => {
            match role {
                SecurityCheckRole::ServerBind => {
                    if uid != local_uid {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket {} uid {uid} does not match euid {local_uid}",
                            socket_path.display()
                        )));
                    }
                    if gid != *allowed_gid {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket {} gid {gid} does not match allowed gid {allowed_gid}",
                            socket_path.display()
                        )));
                    }
                }
                SecurityCheckRole::ClientAttach => {
                    if uid != local_uid && gid != *allowed_gid {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket {} uid {uid} / gid {gid} not permitted by AllowGid({allowed_gid})",
                            socket_path.display()
                        )));
                    }
                }
            }
            if mode != 0o660 {
                return Err(AttachError::InsecurePermissions(format!(
                    "socket {} must have mode 0660 for AllowGid, found {mode:04o}",
                    socket_path.display()
                )));
            }
            Ok(())
        }
        PeerAuthPolicy::AllowUids(uids) => {
            match role {
                SecurityCheckRole::ServerBind => {
                    if uid != local_uid {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket {} uid {uid} does not match euid {local_uid}",
                            socket_path.display()
                        )));
                    }
                }
                SecurityCheckRole::ClientAttach => {
                    if uid != local_uid && !uids.contains(&uid) {
                        return Err(AttachError::InsecurePermissions(format!(
                            "socket {} uid {uid} not permitted by AllowUids",
                            socket_path.display()
                        )));
                    }
                }
            }
            Ok(())
        }
    }
}

pub(crate) fn check_parent_dir_security_with_policy(
    socket_path: &Path,
    policy: &PeerAuthPolicy,
    role: SecurityCheckRole,
) -> Result<(), AttachError> {
    validate_policy_non_empty(policy)?;
    let parent = socket_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| {
            AttachError::InsecurePermissions(
                "socket path must include a parent directory".to_string(),
            )
        })?;
    let meta = std::fs::symlink_metadata(parent).map_err(|e| {
        if e.kind() == ErrorKind::NotFound {
            AttachError::InsecurePermissions(format!(
                "socket parent directory {} does not exist",
                parent.display()
            ))
        } else {
            AttachError::Io(e)
        }
    })?;
    if meta.file_type().is_symlink() {
        return Err(AttachError::InsecurePermissions(format!(
            "socket parent directory {} must not be a symlink",
            parent.display()
        )));
    }
    if !meta.is_dir() {
        return Err(AttachError::InsecurePermissions(format!(
            "socket parent {} is not a directory",
            parent.display()
        )));
    }
    validate_parent_dir_meta(
        parent,
        meta.uid(),
        meta.gid(),
        meta.permissions().mode(),
        current_uid(),
        policy,
        role,
    )
}

pub(crate) fn check_socket_security_with_policy(
    socket_path: &Path,
    policy: &PeerAuthPolicy,
    role: SecurityCheckRole,
) -> Result<(), AttachError> {
    check_parent_dir_security_with_policy(socket_path, policy, role)?;
    let meta = std::fs::symlink_metadata(socket_path)?;
    if meta.file_type().is_symlink() {
        return Err(AttachError::InsecurePermissions(format!(
            "socket {} must not be a symlink",
            socket_path.display()
        )));
    }
    if !meta.file_type().is_socket() {
        return Err(AttachError::InsecurePermissions(format!(
            "path {} is not a Unix domain socket",
            socket_path.display()
        )));
    }
    validate_socket_meta(
        socket_path,
        meta.uid(),
        meta.gid(),
        meta.permissions().mode(),
        current_uid(),
        policy,
        role,
    )
}

/// Query kernel peer `(effective_uid, primary_effective_gid)` via `SO_PEERCRED` (Linux) or
/// `getpeereid` (macOS/BSD). Supplementary groups are not queried.
pub(crate) fn query_peer_creds(stream: &UnixStream) -> Result<(u32, u32), AttachError> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: Zeroed `ucred` is valid for `getsockopt(SO_PEERCRED)`.
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        // SAFETY: `stream.as_raw_fd()` is an open Unix stream socket, and `cred` has `len` bytes.
        let rc = unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&mut cred as *mut libc::ucred).cast::<libc::c_void>(),
                &mut len,
            )
        };
        if rc != 0 {
            return Err(AttachError::Io(std::io::Error::last_os_error()));
        }
        Ok((cred.uid, cred.gid))
    }
    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))]
    {
        let mut uid: libc::uid_t = 0;
        let mut gid: libc::gid_t = 0;
        // SAFETY: `stream.as_raw_fd()` is an open Unix stream socket.
        let rc = unsafe { libc::getpeereid(stream.as_raw_fd(), &mut uid, &mut gid) };
        if rc != 0 {
            return Err(AttachError::Io(std::io::Error::last_os_error()));
        }
        Ok((uid, gid))
    }
    #[cfg(not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    )))]
    {
        let _ = stream;
        Err(AttachError::UnsupportedPlatform)
    }
}

/// Verify kernel peer `(peer_uid, peer_gid)` against `policy`.
///
/// [`PeerAuthPolicy::AllowGid`] matches the peer's **primary effective GID** (`peer_gid == gid`)
/// reported by `SO_PEERCRED` / `getpeereid`; supplementary groups are not queried.
pub(crate) fn authorize_peer_creds(
    peer_uid: u32,
    peer_gid: u32,
    local_uid: u32,
    policy: &PeerAuthPolicy,
) -> Result<(), AttachError> {
    match policy {
        PeerAuthPolicy::SameUid => {
            if peer_uid != local_uid {
                return Err(AttachError::AuthFailed("peer UID mismatch"));
            }
            Ok(())
        }
        PeerAuthPolicy::AllowGid(gid) => {
            if peer_gid != *gid {
                return Err(AttachError::AuthFailed(
                    "peer primary effective GID mismatch",
                ));
            }
            Ok(())
        }
        PeerAuthPolicy::AllowUids(uids) => {
            if uids.is_empty() {
                return Err(AttachError::AuthFailed("peer UID allowlist is empty"));
            }
            if !uids.contains(&peer_uid) {
                return Err(AttachError::AuthFailed("peer UID not in allowlist"));
            }
            Ok(())
        }
    }
}

fn verify_peer_creds(stream: &UnixStream, policy: &PeerAuthPolicy) -> Result<(), AttachError> {
    let (peer_uid, peer_gid) = query_peer_creds(stream)?;
    authorize_peer_creds(peer_uid, peer_gid, current_uid(), policy)
}

fn dup_cloexec(fd: RawFd) -> Result<OwnedFd, AttachError> {
    // SAFETY: `fd` must refer to a valid open descriptor supplied by caller.
    let duplicated = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
    if duplicated < 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `duplicated` is newly allocated and uniquely owned.
    Ok(unsafe { OwnedFd::from_raw_fd(duplicated) })
}

fn send_ack_and_fd(stream: &UnixStream, shm_fd: RawFd, shm_size: u64) -> Result<(), AttachError> {
    let mut payload = [0u8; 10];
    payload[0] = ACK_STATUS_OK;
    payload[1] = 0;
    payload[2..10].copy_from_slice(&shm_size.to_le_bytes());

    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast::<libc::c_void>(),
        iov_len: payload.len(),
    };

    #[repr(C)]
    union CmsgSpace {
        hdr: libc::cmsghdr,
        buf: [u8; 128],
    }
    // SAFETY: Zeroed union satisfies alignment and initialization of `cmsghdr`.
    let mut cmsg_space = CmsgSpace { buf: [0u8; 128] };
    // SAFETY: `CMSG_SPACE` evaluates control message space for one `RawFd`.
    let needed = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize;
    if needed > 128 {
        return Err(AttachError::Protocol(
            "control buffer too small".to_string(),
        ));
    }

    // SAFETY: Standard POSIX `msghdr` initialization referencing stack `iov` and `cmsg_space`.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    // SAFETY: Control pointer cast matches `CMSG_FIRSTHDR` expectations.
    msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() }.cast::<libc::c_void>();
    msg.msg_controllen = needed as _;

    // SAFETY: `msg` has aligned `msg_control` capacity `needed`.
    let cmsg = unsafe { libc::CMSG_FIRSTHDR(&msg) };
    if cmsg.is_null() {
        return Err(AttachError::Protocol(
            "CMSG_FIRSTHDR returned null".to_string(),
        ));
    }
    // SAFETY: Populating `SCM_RIGHTS` header and payload with `shm_fd`.
    unsafe {
        (*cmsg).cmsg_level = libc::SOL_SOCKET;
        (*cmsg).cmsg_type = libc::SCM_RIGHTS;
        (*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) as _;
        let data_ptr = libc::CMSG_DATA(cmsg);
        std::ptr::copy_nonoverlapping(
            (&shm_fd as *const RawFd).cast::<u8>(),
            data_ptr,
            std::mem::size_of::<RawFd>(),
        );
    }

    let sent = loop {
        // SAFETY: `stream` and `msg` remain valid for the duration of `sendmsg`.
        let rc = unsafe { libc::sendmsg(stream.as_raw_fd(), &msg, 0) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                return Err(AttachError::Timeout(
                    "timed out sending SHM descriptor".to_string(),
                ));
            }
            return Err(AttachError::Io(err));
        }
        break rc as usize;
    };
    if sent == 0 {
        return Err(AttachError::Protocol(
            "zero-byte sendmsg while sending SHM descriptor".to_string(),
        ));
    }
    if sent < payload.len()
        && let Err(err) = (&*stream).write_all(&payload[sent..])
    {
        if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
            return Err(AttachError::Timeout(
                "timed out sending trailing attach ack bytes".to_string(),
            ));
        }
        return Err(AttachError::Io(err));
    }
    Ok(())
}

pub(super) fn recv_ack_and_fd(stream: &UnixStream) -> Result<(OwnedFd, usize), AttachError> {
    let mut payload = [0u8; 10];

    #[repr(C)]
    union CmsgSpace {
        hdr: libc::cmsghdr,
        buf: [u8; 128],
    }

    #[cfg(any(
        target_os = "linux",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))]
    let recv_flags = libc::MSG_CMSG_CLOEXEC;
    #[cfg(not(any(
        target_os = "linux",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    )))]
    let recv_flags = 0;

    let (nread_usize, mut cmsg_space, msg_flags, msg_controllen) = loop {
        let mut iov = libc::iovec {
            iov_base: payload.as_mut_ptr().cast::<libc::c_void>(),
            iov_len: payload.len(),
        };
        let mut cmsg_space = CmsgSpace { buf: [0u8; 128] };
        // SAFETY: Zero-initialized `msghdr` pointing to valid `iov` and `cmsg_space`.
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        // SAFETY: Aligned control buffer matching `cmsghdr`.
        msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() }.cast::<libc::c_void>();
        msg.msg_controllen = 128 as _;

        // SAFETY: Receiving handshake response + optional `SCM_RIGHTS` FD.
        let nread = unsafe { libc::recvmsg(stream.as_raw_fd(), &mut msg, recv_flags) };
        if nread < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                return Err(AttachError::Timeout(
                    "timed out receiving SHM descriptor".to_string(),
                ));
            }
            return Err(AttachError::Io(err));
        }
        if nread == 0 {
            return Err(AttachError::Protocol(
                "server closed UDS connection during attach handshake".to_string(),
            ));
        }
        break (
            nread as usize,
            cmsg_space,
            msg.msg_flags,
            msg.msg_controllen,
        );
    };

    let mut received_fds: Vec<OwnedFd> = Vec::new();
    // SAFETY: Reading control header fields populated by `recvmsg`.
    let ctrl_base = unsafe { cmsg_space.buf.as_ptr() } as usize;
    // SAFETY: `buf` is 128 bytes long; `msg_controllen` is clamped to buffer capacity.
    #[allow(
        clippy::unnecessary_cast,
        reason = "libc::msghdr::msg_controllen is u32 on macOS and usize on Linux"
    )]
    let ctrl_len = unsafe { (msg_controllen as usize).min(cmsg_space.buf.len()) };
    let ctrl_end = ctrl_base + ctrl_len;
    // SAFETY: `CMSG_LEN(0)` evaluates the aligned header size with zero data bytes.
    let hdr_data_offset = unsafe { libc::CMSG_LEN(0) } as usize;

    let mut probe_msg: libc::msghdr = unsafe { std::mem::zeroed() };
    // SAFETY: Pointing `probe_msg` only for `CMSG_FIRSTHDR`/`CMSG_NXTHDR` cursor traversal.
    probe_msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() }.cast::<libc::c_void>();
    probe_msg.msg_controllen = ctrl_len as _;

    // SAFETY: Walking validated `cmsg` headers inside `cmsg_space`.
    let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(&probe_msg) };
    while !cmsg.is_null() {
        let cmsg_addr = cmsg as usize;
        if cmsg_addr < ctrl_base || cmsg_addr + std::mem::size_of::<libc::cmsghdr>() > ctrl_end {
            break;
        }
        // SAFETY: `cmsg` lies within `cmsg_space.buf[..ctrl_len]`.
        let hdr = unsafe { &*cmsg };
        let cmsg_len = hdr.cmsg_len as usize;
        if hdr.cmsg_level == libc::SOL_SOCKET
            && hdr.cmsg_type == libc::SCM_RIGHTS
            && cmsg_len >= hdr_data_offset
        {
            // SAFETY: `cmsg` has valid length at least `CMSG_LEN(0)`.
            let data_ptr = unsafe { libc::CMSG_DATA(cmsg) };
            let max_avail = ctrl_end.saturating_sub(data_ptr as usize);
            let payload_bytes = cmsg_len.saturating_sub(hdr_data_offset).min(max_avail);
            let fd_count = payload_bytes / std::mem::size_of::<RawFd>();
            for i in 0..fd_count {
                let mut raw_fd: RawFd = -1;
                // SAFETY: `i * size_of::<RawFd>() + size_of::<RawFd>() <= max_avail`.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        data_ptr.add(i * std::mem::size_of::<RawFd>()),
                        (&mut raw_fd as *mut RawFd).cast::<u8>(),
                        std::mem::size_of::<RawFd>(),
                    );
                }
                if raw_fd >= 0 {
                    // SAFETY: `raw_fd` is newly installed in this process via `SCM_RIGHTS`.
                    unsafe {
                        let _ = libc::fcntl(raw_fd, libc::F_SETFD, libc::FD_CLOEXEC);
                        received_fds.push(OwnedFd::from_raw_fd(raw_fd));
                    }
                }
            }
        }
        // SAFETY: Advancing to subsequent control message header within `msg_control`.
        cmsg = unsafe { libc::CMSG_NXTHDR(&probe_msg, cmsg) };
    }

    if (msg_flags & libc::MSG_CTRUNC) != 0 {
        return Err(AttachError::Protocol(
            "SCM_RIGHTS control data truncated (MSG_CTRUNC)".to_string(),
        ));
    }
    if payload[0] != ACK_STATUS_OK {
        return Err(AttachError::AuthFailed("attach secret verification failed"));
    }
    if nread_usize < payload.len()
        && let Err(err) = (&*stream).read_exact(&mut payload[nread_usize..])
    {
        if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
            return Err(AttachError::Timeout(
                "timed out receiving attach response frame".to_string(),
            ));
        }
        return Err(AttachError::Protocol(format!(
            "truncated attach response frame: {err}"
        )));
    }
    if received_fds.len() > 1 {
        return Err(AttachError::Protocol(format!(
            "expected single SCM_RIGHTS SHM descriptor, got {}",
            received_fds.len()
        )));
    }
    let shm_size_u64 = crate::util::read_u64_le(&payload, 2)
        .ok_or_else(|| AttachError::Protocol("attach ack payload truncated".to_string()))?;
    let shm_size = usize::try_from(shm_size_u64)
        .map_err(|_| AttachError::Protocol("SHM size overflows usize".to_string()))?;

    let owned = received_fds.pop().ok_or_else(|| {
        AttachError::Protocol("server response lacked SCM_RIGHTS SHM descriptor".to_string())
    })?;
    Ok((owned, shm_size))
}

pub(crate) fn read_exact_interruptible(
    stream: &mut UnixStream,
    buf: &mut [u8],
    deadline: Instant,
    stop_flag: Option<&AtomicBool>,
    timeout_msg: &str,
    eof_prefix: &str,
) -> Result<(), AttachError> {
    let mut offset = 0usize;
    while offset < buf.len() {
        if stop_flag.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            return Err(AttachError::Timeout("attach server stopping".to_string()));
        }
        match stream.read(&mut buf[offset..]) {
            Ok(0) => {
                return Err(AttachError::Protocol(format!(
                    "{eof_prefix}: unexpected EOF after {offset} of {} bytes",
                    buf.len()
                )));
            }
            Ok(n) => {
                offset += n;
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(AttachError::Timeout(timeout_msg.to_string()));
                }
                let rem = deadline.saturating_duration_since(now);
                let slice_ms = rem
                    .min(Duration::from_millis(50))
                    .as_millis()
                    .clamp(1, i32::MAX as u128) as i32;
                let mut pfd = libc::pollfd {
                    fd: stream.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: `pfd` covers the live socket descriptor for a bounded poll slice.
                let rc = unsafe { libc::poll(&mut pfd, 1, slice_ms) };
                if rc < 0 {
                    let io_err = std::io::Error::last_os_error();
                    if io_err.kind() == ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(AttachError::Io(io_err));
                }
            }
            Err(err) => {
                return Err(AttachError::Protocol(format!("{eof_prefix}: {err}")));
            }
        }
    }
    Ok(())
}

fn handle_client_connection(
    mut stream: UnixStream,
    secret: &RedactedSecret,
    policy: &PeerAuthPolicy,
    shm_fd: RawFd,
    shm_size: u64,
    timeout: Duration,
    stop_flag: Option<&AtomicBool>,
) -> Result<(), AttachError> {
    validate_timeout(timeout)?;
    let deadline = Instant::now() + timeout;
    if let Err(err) = verify_peer_creds(&stream, policy) {
        let _ = stream.set_write_timeout(Some(Duration::from_millis(10)));
        let _ = stream.write_all(&[ACK_STATUS_REJECTED]);
        return Err(err);
    }
    stream.set_nonblocking(true)?;

    let mut header = [0u8; 8];
    read_exact_interruptible(
        &mut stream,
        &mut header,
        deadline,
        stop_flag,
        "timed out reading attach handshake header",
        "truncated attach handshake header",
    )?;
    if header[0..4] != HANDSHAKE_MAGIC {
        return Err(AttachError::Protocol(
            "invalid attach handshake magic".to_string(),
        ));
    }
    let version = u16::from_le_bytes([header[4], header[5]]);
    if version != HANDSHAKE_VERSION {
        return Err(AttachError::Protocol(format!(
            "unsupported attach handshake version {version}"
        )));
    }
    let secret_len = usize::from(u16::from_le_bytes([header[6], header[7]]));
    if secret_len == 0 || secret_len > MAX_SECRET_BYTES {
        let _ = stream.set_nonblocking(false);
        let _ = stream.set_write_timeout(Some(
            deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_millis(1)),
        ));
        let _ = stream.write_all(&[ACK_STATUS_REJECTED]);
        return Err(AttachError::AuthFailed("invalid attach secret length"));
    }

    let mut candidate = vec![0u8; secret_len];
    read_exact_interruptible(
        &mut stream,
        &mut candidate,
        deadline,
        stop_flag,
        "timed out reading attach secret payload",
        "truncated attach secret payload",
    )?;

    stream.set_nonblocking(false)?;
    let write_rem = deadline.saturating_duration_since(Instant::now());
    if write_rem.is_zero() {
        return Err(AttachError::Timeout(
            "timed out before writing attach handshake response".to_string(),
        ));
    }
    stream.set_write_timeout(Some(write_rem))?;

    if !secret.matches_constant_time(&candidate) {
        let _ = stream.write_all(&[ACK_STATUS_REJECTED]);
        return Err(AttachError::AuthFailed("attach secret verification failed"));
    }

    send_ack_and_fd(&stream, shm_fd, shm_size)
}

struct SocketPathGuard<'a> {
    path: &'a Path,
    armed: bool,
}

impl<'a> SocketPathGuard<'a> {
    fn new(path: &'a Path) -> Self {
        Self { path, armed: true }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for SocketPathGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(self.path);
        }
    }
}

impl BrokerAttachServer {
    /// Validate permissions, bind a `0600` Unix domain socket under [`PeerAuthPolicy::SameUid`],
    /// and hold an `FD_CLOEXEC` duplicate of `shm_fd`.
    pub fn bind(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        shm_fd: RawFd,
        shm_size: usize,
    ) -> Result<Self, AttachError> {
        Self::bind_with_policy(
            socket_path,
            secret,
            shm_fd,
            shm_size,
            PeerAuthPolicy::SameUid,
        )
    }

    /// Validate permissions according to `policy`, bind a Unix domain socket, and hold an
    /// `FD_CLOEXEC` duplicate of `shm_fd`.
    ///
    /// - [`PeerAuthPolicy::SameUid`]: requires `0o700` parent dir owned by `euid`, binds `0o600`.
    /// - [`PeerAuthPolicy::AllowGid`]: requires `0o750` parent dir owned by `euid` with group `gid`,
    ///   binds `0o660` with group `gid`, and checks peer primary effective GID via
    ///   `SO_PEERCRED`/`getpeereid` (supplementary groups are not queried).
    /// - [`PeerAuthPolicy::AllowUids`]: rejects empty allowlists, requires non-group/world-writable
    ///   parent dir owned by `euid`, binds `0o666` gated by kernel UID check before secret exchange.
    pub fn bind_with_policy(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        shm_fd: RawFd,
        shm_size: usize,
        policy: PeerAuthPolicy,
    ) -> Result<Self, AttachError> {
        validate_policy_non_empty(&policy)?;
        let path = socket_path.as_ref().to_path_buf();
        let redacted = RedactedSecret::new(secret.to_vec())?;
        check_parent_dir_security_with_policy(&path, &policy, SecurityCheckRole::ServerBind)?;
        let allow_gid_cpath = if matches!(policy, PeerAuthPolicy::AllowGid(_)) {
            Some(CString::new(path.as_os_str().as_bytes()).map_err(|_| {
                AttachError::InsecurePermissions("socket path contains interior NUL".to_string())
            })?)
        } else {
            None
        };
        if let Ok(meta) = std::fs::symlink_metadata(&path) {
            if meta.file_type().is_socket() {
                std::fs::remove_file(&path)?;
            } else {
                return Err(AttachError::InsecurePermissions(format!(
                    "refusing to overwrite non-socket path {}",
                    path.display()
                )));
            }
        }
        let owned_fd = dup_cloexec(shm_fd)?;
        let effective_size = if shm_size > 0 {
            shm_size as u64
        } else {
            // SAFETY: `owned_fd` is an open file/SHM descriptor.
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            // SAFETY: `fstat` writes into initialized `st`.
            if unsafe { libc::fstat(owned_fd.as_raw_fd(), &mut st) } == 0 && st.st_size > 0 {
                st.st_size as u64
            } else {
                0
            }
        };
        let listener = UnixListener::bind(&path)?;
        let unlink_guard = SocketPathGuard::new(&path);
        match policy {
            PeerAuthPolicy::SameUid => {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
            }
            PeerAuthPolicy::AllowUids(_) => {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666))?;
            }
            PeerAuthPolicy::AllowGid(gid) => {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
                let meta = std::fs::symlink_metadata(&path)?;
                if meta.gid() != gid {
                    let cpath = allow_gid_cpath.as_ref().expect("validated before bind");
                    // SAFETY: `cpath` is a valid NUL-terminated path `CString`; `uid_t::MAX` preserves UID.
                    if unsafe { libc::chown(cpath.as_ptr(), libc::uid_t::MAX, gid) } != 0 {
                        return Err(AttachError::Io(std::io::Error::last_os_error()));
                    }
                }
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o660))?;
            }
        }
        unlink_guard.disarm();
        Ok(Self {
            socket_path: path,
            listener,
            shm_fd: owned_fd,
            policy,
            shm_size: effective_size,
            secret: redacted,
        })
    }

    /// Accept and authenticate a single client connection within `timeout`, delivering `shm_fd`.
    pub fn serve_one(&self, timeout: Duration) -> Result<(), AttachError> {
        validate_timeout(timeout)?;
        let stream = self.accept_with_timeout(timeout)?;
        handle_client_connection(
            stream,
            &self.secret,
            &self.policy,
            self.shm_fd.as_raw_fd(),
            self.shm_size,
            timeout,
            None,
        )
    }

    fn accept_with_timeout(&self, timeout: Duration) -> Result<UnixStream, AttachError> {
        let deadline = std::time::Instant::now() + timeout;
        self.listener.set_nonblocking(true)?;
        loop {
            match self.listener.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    return Ok(stream);
                }
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    let now = std::time::Instant::now();
                    if now >= deadline {
                        return Err(AttachError::Timeout(
                            "timed out waiting for UDS attach connection".to_string(),
                        ));
                    }
                    let rem = deadline.saturating_duration_since(now);
                    let ms = rem.as_millis().min(i32::MAX as u128) as i32;
                    let mut pfd = libc::pollfd {
                        fd: self.listener.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    // SAFETY: `pfd` points to one valid `pollfd` covering the open listener fd.
                    let rc = unsafe { libc::poll(&mut pfd, 1, ms.max(1)) };
                    if rc < 0 {
                        let io_err = std::io::Error::last_os_error();
                        if io_err.kind() == ErrorKind::Interrupted {
                            continue;
                        }
                        return Err(AttachError::Io(io_err));
                    }
                }
                Err(err) => return Err(AttachError::Io(err)),
            }
        }
    }

    /// Spawn a background accept loop servicing attach requests until [`AttachServerHandle::stop`].
    pub fn start_background(self) -> Result<AttachServerHandle, AttachError> {
        let stop_flag = Arc::new(AtomicBool::new(false));
        #[cfg(test)]
        let accepted_count = Arc::new(AtomicUsize::new(0));
        let stop_worker = Arc::clone(&stop_flag);
        #[cfg(test)]
        let accepted_worker = Arc::clone(&accepted_count);
        let socket_path = self.socket_path.clone();
        self.listener.set_nonblocking(true)?;
        let handle = std::thread::Builder::new()
            .name("vtb-broker-uds".to_string())
            .spawn(move || {
                while !stop_worker.load(Ordering::Acquire) {
                    let mut pfd = libc::pollfd {
                        fd: self.listener.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    // SAFETY: `pfd` covers the live listener descriptor for a 50ms poll slice.
                    let rc = unsafe { libc::poll(&mut pfd, 1, 50) };
                    if rc <= 0 || stop_worker.load(Ordering::Acquire) {
                        continue;
                    }
                    if let Ok((stream, _)) = self.listener.accept() {
                        #[cfg(test)]
                        accepted_worker.fetch_add(1, Ordering::Release);
                        let _ = handle_client_connection(
                            stream,
                            &self.secret,
                            &self.policy,
                            self.shm_fd.as_raw_fd(),
                            self.shm_size,
                            Duration::from_secs(5),
                            Some(&stop_worker),
                        );
                    }
                }
            })?;
        Ok(AttachServerHandle {
            socket_path,
            stop_flag,
            #[cfg(test)]
            accepted_count,
            thread: Mutex::new(Some(handle)),
        })
    }
}

impl BrokerAttachClient {
    /// Verify local socket directory and socket permissions under [`PeerAuthPolicy::SameUid`]
    /// before connecting, authenticate peer UID + constant-time secret, and return
    /// `(OwnedFd, shm_size)`.
    pub fn attach(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        timeout: Duration,
    ) -> Result<(OwnedFd, usize), AttachError> {
        Self::attach_with_policy(socket_path, secret, PeerAuthPolicy::SameUid, timeout)
    }

    /// Verify local socket directory and socket permissions according to `policy` before
    /// connecting, authenticate peer credentials via `SO_PEERCRED`/`getpeereid` + constant-time
    /// secret, and return `(OwnedFd, shm_size)`.
    pub fn attach_with_policy(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        policy: PeerAuthPolicy,
        timeout: Duration,
    ) -> Result<(OwnedFd, usize), AttachError> {
        validate_timeout(timeout)?;
        validate_policy_non_empty(&policy)?;
        let redacted = RedactedSecret::new(secret.to_vec())?;
        let path = socket_path.as_ref();
        check_socket_security_with_policy(path, &policy, SecurityCheckRole::ClientAttach)?;

        let mut stream = UnixStream::connect(path)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        verify_peer_creds(&stream, &policy)?;

        let mut frame = Vec::with_capacity(8 + redacted.bytes.len());
        frame.extend_from_slice(&HANDSHAKE_MAGIC);
        frame.extend_from_slice(&HANDSHAKE_VERSION.to_le_bytes());
        frame.extend_from_slice(&(redacted.bytes.len() as u16).to_le_bytes());
        frame.extend_from_slice(&redacted.bytes);
        if let Err(err) = stream.write_all(&frame) {
            if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                return Err(AttachError::Timeout(
                    "timed out sending attach handshake".to_string(),
                ));
            }
            if matches!(
                err.kind(),
                ErrorKind::BrokenPipe | ErrorKind::ConnectionReset
            ) && let Err(ack_err @ AttachError::AuthFailed(_)) = recv_ack_and_fd(&stream)
            {
                return Err(ack_err);
            }
            return Err(AttachError::Io(err));
        }

        recv_ack_and_fd(&stream)
    }
}
