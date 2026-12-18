//! Peer-credential authenticated broker attachment handshake (`SCM_RIGHTS` UDS on Unix,
//! user-SID Named Pipes with `DuplicateHandle` on Windows).

use std::fmt;
#[cfg(any(unix, windows))]
use std::io::ErrorKind;
#[cfg(unix)]
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
#[cfg(unix)]
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};
#[cfg(windows)]
use std::os::windows::io::{AsRawHandle, FromRawHandle, IntoRawHandle, OwnedHandle, RawHandle};
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::atomic::AtomicBool;
#[cfg(all(any(unix, windows), test))]
use std::sync::atomic::AtomicUsize;
#[cfg(any(unix, all(windows, test)))]
use std::sync::atomic::Ordering;
#[cfg(any(unix, windows))]
use std::sync::{Arc, Mutex};
#[cfg(any(unix, windows))]
use std::thread::JoinHandle;
#[cfg(not(any(unix, windows)))]
use std::time::Duration;
#[cfg(any(unix, windows))]
use std::time::{Duration, Instant};

#[cfg(any(unix, windows))]
use sha2::{Digest, Sha256};

/// Platform-native raw handle type for broker SHM attachment.
#[cfg(unix)]
pub type AttachRawHandle = RawFd;
/// Platform-native raw handle type for broker SHM attachment.
#[cfg(windows)]
pub type AttachRawHandle = RawHandle;

/// Platform-native owned handle type for broker SHM attachment.
#[cfg(unix)]
pub type AttachOwnedHandle = OwnedFd;
/// Platform-native owned handle type for broker SHM attachment.
#[cfg(windows)]
pub type AttachOwnedHandle = OwnedHandle;

#[cfg(any(unix, windows))]
fn validate_timeout(timeout: Duration) -> Result<(), AttachError> {
    if timeout.is_zero() {
        return Err(AttachError::Timeout(
            "attach timeout must be positive".to_string(),
        ));
    }
    Ok(())
}

const HANDSHAKE_MAGIC: [u8; 4] = *b"VTBA";
#[cfg(any(unix, windows))]
const HANDSHAKE_VERSION: u16 = 1;
#[cfg(any(unix, windows))]
const MAX_SECRET_BYTES: usize = 256;
#[cfg(any(unix, windows))]
const ACK_STATUS_OK: u8 = 0;
#[cfg(any(unix, windows))]
const ACK_STATUS_REJECTED: u8 = 1;

/// Typed errors returned during authenticated broker Unix domain socket attachment.
#[derive(Debug, thiserror::Error)]
pub enum AttachError {
    #[error("broker authentication failed: {0}")]
    AuthFailed(&'static str),
    #[error("insecure broker socket permissions: {0}")]
    InsecurePermissions(String),
    #[error("broker attach handshake timed out: {0}")]
    Timeout(String),
    #[error("invalid broker attach handshake protocol frame: {0}")]
    Protocol(String),
    #[error("broker attach I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("authenticated broker attach is only supported on Unix and Windows platforms")]
    UnsupportedPlatform,
}

#[cfg(any(unix, windows))]
#[derive(Clone)]
struct RedactedSecret {
    bytes: Vec<u8>,
}

#[cfg(any(unix, windows))]
impl fmt::Debug for RedactedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

#[cfg(any(unix, windows))]
impl RedactedSecret {
    fn new(secret: Vec<u8>) -> Result<Self, AttachError> {
        if secret.is_empty() || secret.len() > MAX_SECRET_BYTES {
            return Err(AttachError::AuthFailed(
                "attach secret length must be in 1..=256 bytes",
            ));
        }
        Ok(Self { bytes: secret })
    }

    fn matches_constant_time(&self, candidate: &[u8]) -> bool {
        let expected_hash = Sha256::digest(&self.bytes);
        let candidate_hash = Sha256::digest(candidate);
        let mut diff = u8::from(self.bytes.len() != candidate.len());
        for (a, b) in expected_hash.iter().zip(candidate_hash.iter()) {
            diff |= std::hint::black_box(a ^ b);
        }
        std::hint::black_box(diff) == 0
    }
}

#[cfg(unix)]
fn current_uid() -> u32 {
    // SAFETY: `geteuid()` has no preconditions and always succeeds on Unix.
    unsafe { libc::geteuid() }
}

#[cfg(unix)]
fn check_parent_dir_security(socket_path: &Path) -> Result<(), AttachError> {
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
    let expected_uid = current_uid();
    if meta.uid() != expected_uid {
        return Err(AttachError::InsecurePermissions(format!(
            "socket parent directory {} uid {} does not match euid {expected_uid}",
            parent.display(),
            meta.uid()
        )));
    }
    let mode = meta.permissions().mode() & 0o777;
    if mode != 0o700 {
        return Err(AttachError::InsecurePermissions(format!(
            "socket parent directory {} must have mode 0700, found {mode:04o}",
            parent.display()
        )));
    }
    Ok(())
}

#[cfg(unix)]
fn check_socket_security(socket_path: &Path) -> Result<(), AttachError> {
    check_parent_dir_security(socket_path)?;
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
    let expected_uid = current_uid();
    if meta.uid() != expected_uid {
        return Err(AttachError::InsecurePermissions(format!(
            "socket {} uid {} does not match euid {expected_uid}",
            socket_path.display(),
            meta.uid()
        )));
    }
    let mode = meta.permissions().mode() & 0o777;
    if mode != 0o600 {
        return Err(AttachError::InsecurePermissions(format!(
            "socket {} must have mode 0600, found {mode:04o}",
            socket_path.display()
        )));
    }
    Ok(())
}

#[cfg(unix)]
fn verify_peer_uid(stream: &UnixStream) -> Result<(), AttachError> {
    let expected_uid = current_uid();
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
        if cred.uid != expected_uid {
            return Err(AttachError::AuthFailed("peer UID mismatch"));
        }
        Ok(())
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
        if uid != expected_uid {
            return Err(AttachError::AuthFailed("peer UID mismatch"));
        }
        Ok(())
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
        let _ = (stream, expected_uid);
        Err(AttachError::UnsupportedPlatform)
    }
}

#[cfg(unix)]
fn dup_cloexec(fd: RawFd) -> Result<OwnedFd, AttachError> {
    // SAFETY: `fd` must refer to a valid open descriptor supplied by caller.
    let duplicated = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
    if duplicated < 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `duplicated` is newly allocated and uniquely owned.
    Ok(unsafe { OwnedFd::from_raw_fd(duplicated) })
}

#[cfg(unix)]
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

#[cfg(unix)]
fn recv_ack_and_fd(stream: &UnixStream) -> Result<(OwnedFd, usize), AttachError> {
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
    let shm_size_u64 = u64::from_le_bytes(payload[2..10].try_into().expect("8-byte slice"));
    let shm_size = usize::try_from(shm_size_u64)
        .map_err(|_| AttachError::Protocol("SHM size overflows usize".to_string()))?;

    let owned = received_fds.pop().ok_or_else(|| {
        AttachError::Protocol("server response lacked SCM_RIGHTS SHM descriptor".to_string())
    })?;
    Ok((owned, shm_size))
}

#[cfg(unix)]
fn read_exact_interruptible(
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

#[cfg(unix)]
fn handle_client_connection(
    mut stream: UnixStream,
    secret: &RedactedSecret,
    shm_fd: RawFd,
    shm_size: u64,
    timeout: Duration,
    stop_flag: Option<&AtomicBool>,
) -> Result<(), AttachError> {
    validate_timeout(timeout)?;
    let deadline = Instant::now() + timeout;
    verify_peer_uid(&stream)?;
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

/// Authenticated broker attachment server (`SCM_RIGHTS` UDS on Unix, Named Pipe on Windows).
pub struct BrokerAttachServer {
    socket_path: PathBuf,
    #[cfg(unix)]
    listener: UnixListener,
    #[cfg(unix)]
    shm_fd: OwnedFd,
    #[cfg(windows)]
    pipe_handle: OwnedHandle,
    #[cfg(windows)]
    shm_handle: OwnedHandle,
    #[cfg(windows)]
    stop_event: Arc<OwnedHandle>,
    #[cfg(any(unix, windows))]
    shm_size: u64,
    #[cfg(any(unix, windows))]
    secret: RedactedSecret,
}

impl fmt::Debug for BrokerAttachServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("BrokerAttachServer");
        s.field("socket_path", &self.socket_path);
        #[cfg(any(unix, windows))]
        s.field("secret", &self.secret);
        s.finish()
    }
}

#[cfg(windows)]
struct LocalSecurityDescriptor(windows_sys::Win32::Security::PSECURITY_DESCRIPTOR);

#[cfg(windows)]
impl Drop for LocalSecurityDescriptor {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was allocated by `ConvertStringSecurityDescriptorToSecurityDescriptorW`.
            unsafe {
                windows_sys::Win32::Foundation::LocalFree(self.0);
            }
        }
    }
}

#[cfg(windows)]
struct PipeConnectionGuard(RawHandle);

#[cfg(windows)]
impl Drop for PipeConnectionGuard {
    fn drop(&mut self) {
        // SAFETY: `self.0` is an open server named pipe handle.
        unsafe {
            let _ = windows_sys::Win32::System::Pipes::DisconnectNamedPipe(self.0);
        }
    }
}

#[cfg(windows)]
fn derive_pipe_name(socket_path: &Path) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    let raw = socket_path.to_string_lossy();
    let pipe_str = if raw.starts_with(r"\\.\pipe\") {
        raw.into_owned()
    } else {
        let hash = crate::broker::stable_hash64(raw.as_bytes());
        format!(r"\\.\pipe\vtb-attach-{hash:016x}")
    };
    std::ffi::OsStr::new(&pipe_str)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

#[cfg(windows)]
fn current_process_user_token_buf() -> Result<Vec<usize>, AttachError> {
    use windows_sys::Win32::Security::{GetTokenInformation, TOKEN_QUERY, TokenUser};
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    let mut token_raw = std::ptr::null_mut();
    // SAFETY: `GetCurrentProcess()` returns a pseudo-handle; `token_raw` receives the token handle.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token_raw) } == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `token_raw` was just opened by `OpenProcessToken`.
    let token = unsafe { OwnedHandle::from_raw_handle(token_raw) };

    let mut needed: u32 = 0;
    // SAFETY: Querying required buffer length for `TokenUser`.
    unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            std::ptr::null_mut(),
            0,
            &mut needed,
        );
    }
    if needed == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    let word_count = (needed as usize).div_ceil(std::mem::size_of::<usize>());
    let mut buf = vec![0usize; word_count];
    let buf_bytes = (word_count * std::mem::size_of::<usize>()) as u32;
    // SAFETY: `buf` is `usize`-aligned and holds at least `needed` bytes.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            buf.as_mut_ptr().cast(),
            buf_bytes,
            &mut needed,
        )
    } == 0
    {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    Ok(buf)
}

#[cfg(windows)]
fn build_current_user_dacl() -> Result<LocalSecurityDescriptor, AttachError> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Authorization::{
        ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        SDDL_REVISION_1,
    };
    use windows_sys::Win32::Security::{PSECURITY_DESCRIPTOR, TOKEN_USER};

    let buf = current_process_user_token_buf()?;
    // SAFETY: `current_process_user_token_buf` initializes `TOKEN_USER` at the start of `buf`.
    let token_user = unsafe { &*(buf.as_ptr().cast::<TOKEN_USER>()) };

    let mut sid_wide: windows_sys::core::PWSTR = std::ptr::null_mut();
    // SAFETY: `token_user.User.Sid` points to a valid SID within `buf`.
    if unsafe { ConvertSidToStringSidW(token_user.User.Sid, &mut sid_wide) } == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    let sid_string = {
        let mut len = 0usize;
        // SAFETY: `sid_wide` is NUL-terminated by `ConvertSidToStringSidW`.
        while unsafe { *sid_wide.add(len) } != 0 {
            len += 1;
        }
        // SAFETY: `sid_wide` holds `len` UTF-16 code units.
        let slice = unsafe { std::slice::from_raw_parts(sid_wide, len) };
        let s = String::from_utf16_lossy(slice);
        // SAFETY: `sid_wide` was allocated by `ConvertSidToStringSidW`.
        unsafe { LocalFree(sid_wide.cast()) };
        s
    };

    let sddl = format!("D:(A;;GA;;;{sid_string})");
    let sddl_wide: Vec<u16> = std::ffi::OsStr::new(&sddl)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
    // SAFETY: `sddl_wide` is a NUL-terminated UTF-16 SDDL string.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl_wide.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    Ok(LocalSecurityDescriptor(sd))
}

#[cfg(windows)]
fn verify_win_pipe_owner(pipe_handle: RawHandle) -> Result<(), AttachError> {
    use windows_sys::Win32::Foundation::ERROR_SUCCESS;
    use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_KERNEL_OBJECT};
    use windows_sys::Win32::Security::{
        EqualSid, OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID, TOKEN_USER,
    };

    let mut owner_sid: PSID = std::ptr::null_mut();
    let mut sd_raw: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
    // SAFETY: `pipe_handle` is an open named pipe kernel handle; `GetSecurityInfo` allocates
    // `sd_raw` via `LocalAlloc` and populates `owner_sid` pointing inside it.
    let status = unsafe {
        GetSecurityInfo(
            pipe_handle,
            SE_KERNEL_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner_sid,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut sd_raw,
        )
    };
    let _sd = LocalSecurityDescriptor(sd_raw);
    if status != ERROR_SUCCESS {
        return Err(AttachError::Io(std::io::Error::from_raw_os_error(
            status as i32,
        )));
    }
    if owner_sid.is_null() {
        return Err(AttachError::InsecurePermissions(
            "named pipe has no owner SID".to_string(),
        ));
    }

    let user_buf = current_process_user_token_buf()?;
    // SAFETY: `current_process_user_token_buf` initializes `TOKEN_USER` at the start of `user_buf`.
    let token_user = unsafe { &*(user_buf.as_ptr().cast::<TOKEN_USER>()) };
    // SAFETY: `owner_sid` (within `_sd`) and `token_user.User.Sid` (within `user_buf`) are valid SIDs.
    if unsafe { EqualSid(owner_sid, token_user.User.Sid) } == 0 {
        return Err(AttachError::InsecurePermissions(
            "named pipe owner SID does not match current user".to_string(),
        ));
    }
    Ok(())
}

#[cfg(windows)]
fn create_manual_reset_event() -> Result<OwnedHandle, AttachError> {
    use windows_sys::Win32::Foundation::{FALSE, TRUE};
    use windows_sys::Win32::System::Threading::CreateEventW;

    // SAFETY: Creating an unnamed manual-reset initially non-signaled Event.
    let raw = unsafe { CreateEventW(std::ptr::null(), TRUE, FALSE, std::ptr::null()) };
    if raw.is_null() {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `raw` is a newly created valid Event handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

#[cfg(windows)]
fn cancel_pending_overlapped(
    handle: RawHandle,
    overlapped: &mut windows_sys::Win32::System::IO::OVERLAPPED,
) {
    use windows_sys::Win32::Foundation::TRUE;
    use windows_sys::Win32::System::IO::{CancelIoEx, GetOverlappedResult};

    // SAFETY: `handle` is open and `overlapped` points to the pending `OVERLAPPED` structure.
    unsafe {
        let _ = CancelIoEx(handle, overlapped);
        let mut transferred: u32 = 0;
        let _ = GetOverlappedResult(handle, overlapped, &mut transferred, TRUE);
    }
}

#[cfg(windows)]
fn connect_named_pipe_overlapped(
    pipe_handle: RawHandle,
    connect_event: RawHandle,
    stop_event: RawHandle,
    deadline: Option<Instant>,
) -> Result<bool, AttachError> {
    use windows_sys::Win32::Foundation::{
        ERROR_IO_PENDING, ERROR_NO_DATA, ERROR_PIPE_CONNECTED, FALSE, GetLastError, WAIT_FAILED,
        WAIT_OBJECT_0, WAIT_TIMEOUT,
    };
    use windows_sys::Win32::System::IO::{GetOverlappedResult, OVERLAPPED};
    use windows_sys::Win32::System::Pipes::{ConnectNamedPipe, DisconnectNamedPipe};
    use windows_sys::Win32::System::Threading::{
        INFINITE, ResetEvent, WaitForMultipleObjects, WaitForSingleObject,
    };

    loop {
        // SAFETY: `stop_event` is an open Event handle.
        if unsafe { WaitForSingleObject(stop_event, 0) } == WAIT_OBJECT_0 {
            return Ok(false);
        }
        if let Some(dl) = deadline
            && Instant::now() >= dl
        {
            return Err(AttachError::Timeout(
                "timed out waiting for named pipe attach connection".to_string(),
            ));
        }

        // SAFETY: `connect_event` is an open manual-reset Event handle.
        unsafe {
            let _ = ResetEvent(connect_event);
        }
        // SAFETY: Zeroed `OVERLAPPED` is valid with `hEvent` initialized before `ConnectNamedPipe`.
        let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
        overlapped.hEvent = connect_event;

        // SAFETY: `pipe_handle` is an overlapped named pipe handle and `overlapped` lives until completion/cancel.
        let ok = unsafe { ConnectNamedPipe(pipe_handle, &mut overlapped) };
        if ok != 0 {
            return Ok(true);
        }
        // SAFETY: `GetLastError` reads the calling thread's last-error value.
        let err = unsafe { GetLastError() };
        if err == ERROR_PIPE_CONNECTED {
            return Ok(true);
        }
        if err == ERROR_NO_DATA {
            // SAFETY: Client closed before `ConnectNamedPipe`; reset the single-instance pipe and retry.
            unsafe {
                let _ = DisconnectNamedPipe(pipe_handle);
            }
            std::thread::yield_now();
            continue;
        }
        if err != ERROR_IO_PENDING {
            return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                err as i32,
            )));
        }

        let timeout_ms = match deadline {
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    cancel_pending_overlapped(pipe_handle, &mut overlapped);
                    return Err(AttachError::Timeout(
                        "timed out waiting for named pipe attach connection".to_string(),
                    ));
                }
                dl.saturating_duration_since(now)
                    .as_millis()
                    .clamp(1, (u32::MAX - 1) as u128) as u32
            }
            None => INFINITE,
        };

        let handles = [connect_event, stop_event];
        // SAFETY: Both handles in `handles` are open waitable Event handles.
        let wait_rc = unsafe { WaitForMultipleObjects(2, handles.as_ptr(), FALSE, timeout_ms) };
        match wait_rc {
            WAIT_OBJECT_0 => {
                let mut transferred: u32 = 0;
                // SAFETY: `connect_event` signaled completion of `overlapped`.
                if unsafe { GetOverlappedResult(pipe_handle, &overlapped, &mut transferred, FALSE) }
                    == 0
                {
                    // SAFETY: `GetLastError` reads the calling thread's last-error value.
                    let ov_err = unsafe { GetLastError() };
                    if ov_err == ERROR_NO_DATA {
                        // SAFETY: Client disconnected prematurely; reset the pipe instance and retry.
                        unsafe {
                            let _ = DisconnectNamedPipe(pipe_handle);
                        }
                        continue;
                    }
                    return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                        ov_err as i32,
                    )));
                }
                return Ok(true);
            }
            rc if rc == WAIT_OBJECT_0 + 1 => {
                cancel_pending_overlapped(pipe_handle, &mut overlapped);
                return Ok(false);
            }
            WAIT_TIMEOUT => {
                cancel_pending_overlapped(pipe_handle, &mut overlapped);
                return Err(AttachError::Timeout(
                    "timed out waiting for named pipe attach connection".to_string(),
                ));
            }
            WAIT_FAILED => {
                let io_err = std::io::Error::last_os_error();
                cancel_pending_overlapped(pipe_handle, &mut overlapped);
                return Err(AttachError::Io(io_err));
            }
            other => {
                cancel_pending_overlapped(pipe_handle, &mut overlapped);
                return Err(AttachError::Io(std::io::Error::other(format!(
                    "WaitForMultipleObjects returned unexpected status {other}"
                ))));
            }
        }
    }
}

#[cfg(windows)]
fn wait_overlapped_io(
    handle: RawHandle,
    overlapped: &mut windows_sys::Win32::System::IO::OVERLAPPED,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    deadline: Instant,
    timeout_msg: &str,
) -> Result<u32, AttachError> {
    use windows_sys::Win32::Foundation::{
        ERROR_BROKEN_PIPE, FALSE, GetLastError, WAIT_FAILED, WAIT_OBJECT_0, WAIT_TIMEOUT,
    };
    use windows_sys::Win32::System::IO::GetOverlappedResult;
    use windows_sys::Win32::System::Threading::{WaitForMultipleObjects, WaitForSingleObject};

    let now = Instant::now();
    if now >= deadline {
        cancel_pending_overlapped(handle, overlapped);
        return Err(AttachError::Timeout(timeout_msg.to_string()));
    }
    let timeout_ms = deadline
        .saturating_duration_since(now)
        .as_millis()
        .clamp(1, (u32::MAX - 1) as u128) as u32;

    let wait_rc = if let Some(stop) = stop_event {
        let handles = [io_event, stop];
        // SAFETY: Both `io_event` and `stop` are open Event handles.
        unsafe { WaitForMultipleObjects(2, handles.as_ptr(), FALSE, timeout_ms) }
    } else {
        // SAFETY: `io_event` is an open Event handle.
        unsafe { WaitForSingleObject(io_event, timeout_ms) }
    };

    match wait_rc {
        WAIT_OBJECT_0 => {
            let mut transferred: u32 = 0;
            // SAFETY: `io_event` signaled completion of `overlapped`.
            if unsafe { GetOverlappedResult(handle, overlapped, &mut transferred, FALSE) } == 0 {
                // SAFETY: `GetLastError` reads the calling thread's last-error value.
                let err = unsafe { GetLastError() };
                if err == ERROR_BROKEN_PIPE {
                    return Ok(0);
                }
                return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                    err as i32,
                )));
            }
            Ok(transferred)
        }
        rc if stop_event.is_some() && rc == WAIT_OBJECT_0 + 1 => {
            cancel_pending_overlapped(handle, overlapped);
            Err(AttachError::Timeout("attach server stopping".to_string()))
        }
        WAIT_TIMEOUT => {
            cancel_pending_overlapped(handle, overlapped);
            Err(AttachError::Timeout(timeout_msg.to_string()))
        }
        WAIT_FAILED => {
            let io_err = std::io::Error::last_os_error();
            cancel_pending_overlapped(handle, overlapped);
            Err(AttachError::Io(io_err))
        }
        other => {
            cancel_pending_overlapped(handle, overlapped);
            Err(AttachError::Io(std::io::Error::other(format!(
                "WaitForMultipleObjects returned unexpected status {other}"
            ))))
        }
    }
}

#[cfg(windows)]
fn read_some_overlapped(
    handle: RawHandle,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    buf: &mut [u8],
    deadline: Instant,
    timeout_msg: &str,
) -> Result<usize, AttachError> {
    use windows_sys::Win32::Foundation::{ERROR_BROKEN_PIPE, ERROR_IO_PENDING, GetLastError};
    use windows_sys::Win32::Storage::FileSystem::ReadFile;
    use windows_sys::Win32::System::IO::OVERLAPPED;
    use windows_sys::Win32::System::Threading::ResetEvent;

    // SAFETY: `io_event` is an open manual-reset Event handle.
    unsafe {
        let _ = ResetEvent(io_event);
    }
    // SAFETY: Zeroed `OVERLAPPED` is valid with `hEvent` set before `ReadFile`.
    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    overlapped.hEvent = io_event;
    let to_read = buf.len().min(u32::MAX as usize) as u32;
    let mut bytes_read: u32 = 0;

    // SAFETY: `handle` is an overlapped pipe handle and `buf` is valid writable storage for `to_read` bytes.
    let ok = unsafe {
        ReadFile(
            handle,
            buf.as_mut_ptr(),
            to_read,
            &mut bytes_read,
            &mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(bytes_read as usize);
    }
    // SAFETY: `GetLastError` reads the calling thread's last-error value.
    let err = unsafe { GetLastError() };
    if err == ERROR_BROKEN_PIPE {
        return Ok(0);
    }
    if err == ERROR_IO_PENDING {
        let transferred = wait_overlapped_io(
            handle,
            &mut overlapped,
            io_event,
            stop_event,
            deadline,
            timeout_msg,
        )?;
        return Ok(transferred as usize);
    }
    Err(AttachError::Io(std::io::Error::from_raw_os_error(
        err as i32,
    )))
}

#[cfg(windows)]
fn read_exact_overlapped(
    handle: RawHandle,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    buf: &mut [u8],
    deadline: Instant,
    timeout_msg: &str,
    eof_prefix: &str,
) -> Result<(), AttachError> {
    let mut offset = 0usize;
    while offset < buf.len() {
        let n = read_some_overlapped(
            handle,
            io_event,
            stop_event,
            &mut buf[offset..],
            deadline,
            timeout_msg,
        )?;
        if n == 0 {
            return Err(AttachError::Protocol(format!(
                "{eof_prefix}: unexpected EOF after {offset} of {} bytes",
                buf.len()
            )));
        }
        offset += n;
    }
    Ok(())
}

#[cfg(windows)]
fn write_all_overlapped(
    handle: RawHandle,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    buf: &[u8],
    deadline: Instant,
    timeout_msg: &str,
) -> Result<(), AttachError> {
    use windows_sys::Win32::Foundation::{ERROR_IO_PENDING, GetLastError};
    use windows_sys::Win32::Storage::FileSystem::WriteFile;
    use windows_sys::Win32::System::IO::OVERLAPPED;
    use windows_sys::Win32::System::Threading::ResetEvent;

    let mut offset = 0usize;
    while offset < buf.len() {
        // SAFETY: `io_event` is an open manual-reset Event handle.
        unsafe {
            let _ = ResetEvent(io_event);
        }
        // SAFETY: Zeroed `OVERLAPPED` is valid with `hEvent` set before `WriteFile`.
        let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
        overlapped.hEvent = io_event;
        let to_write = (buf.len() - offset).min(u32::MAX as usize) as u32;
        let mut written: u32 = 0;

        // SAFETY: `handle` is an overlapped pipe handle and `buf[offset..]` has `to_write` readable bytes.
        let ok = unsafe {
            WriteFile(
                handle,
                buf[offset..].as_ptr(),
                to_write,
                &mut written,
                &mut overlapped,
            )
        };
        let chunk_written = if ok != 0 {
            written as usize
        } else {
            // SAFETY: `GetLastError` reads the calling thread's last-error value.
            let err = unsafe { GetLastError() };
            if err == ERROR_IO_PENDING {
                wait_overlapped_io(
                    handle,
                    &mut overlapped,
                    io_event,
                    stop_event,
                    deadline,
                    timeout_msg,
                )? as usize
            } else {
                return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                    err as i32,
                )));
            }
        };
        if chunk_written == 0 {
            return Err(AttachError::Protocol(
                "zero-byte write while sending named pipe attach frame".to_string(),
            ));
        }
        offset += chunk_written;
    }
    Ok(())
}

#[cfg(windows)]
fn wait_pipe_client_eof(
    pipe_handle: RawHandle,
    io_event: RawHandle,
    stop_event: Option<RawHandle>,
    deadline: Instant,
) {
    let eof_deadline = deadline.min(Instant::now() + Duration::from_millis(250));
    let mut drain = [0u8; 16];
    while Instant::now() < eof_deadline {
        match read_some_overlapped(
            pipe_handle,
            io_event,
            stop_event,
            &mut drain,
            eof_deadline,
            "timed out waiting for client pipe close",
        ) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }
}

#[cfg(windows)]
fn handle_win_client_connection(
    pipe_handle: RawHandle,
    secret: &RedactedSecret,
    shm_handle: RawHandle,
    shm_size: u64,
    timeout: Duration,
    stop_event: &OwnedHandle,
) -> Result<(), AttachError> {
    use windows_sys::Win32::Foundation::{
        DUPLICATE_CLOSE_SOURCE, DUPLICATE_SAME_ACCESS, DuplicateHandle, FALSE, HANDLE,
    };
    use windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId;
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, OpenProcess, PROCESS_DUP_HANDLE,
    };

    validate_timeout(timeout)?;
    let deadline = Instant::now() + timeout;
    let io_event = create_manual_reset_event()?;
    let stop_raw = Some(stop_event.as_raw_handle());

    let mut header = [0u8; 8];
    read_exact_overlapped(
        pipe_handle,
        io_event.as_raw_handle(),
        stop_raw,
        &mut header,
        deadline,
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
        let _ = write_all_overlapped(
            pipe_handle,
            io_event.as_raw_handle(),
            stop_raw,
            &[ACK_STATUS_REJECTED],
            deadline.max(Instant::now() + Duration::from_millis(1)),
            "timed out writing rejection",
        );
        wait_pipe_client_eof(pipe_handle, io_event.as_raw_handle(), stop_raw, deadline);
        return Err(AttachError::AuthFailed("invalid attach secret length"));
    }

    let mut candidate = vec![0u8; secret_len];
    read_exact_overlapped(
        pipe_handle,
        io_event.as_raw_handle(),
        stop_raw,
        &mut candidate,
        deadline,
        "timed out reading attach secret payload",
        "truncated attach secret payload",
    )?;

    if !secret.matches_constant_time(&candidate) {
        let _ = write_all_overlapped(
            pipe_handle,
            io_event.as_raw_handle(),
            stop_raw,
            &[ACK_STATUS_REJECTED],
            deadline.max(Instant::now() + Duration::from_millis(1)),
            "timed out writing rejection",
        );
        wait_pipe_client_eof(pipe_handle, io_event.as_raw_handle(), stop_raw, deadline);
        return Err(AttachError::AuthFailed("attach secret verification failed"));
    }

    let mut client_pid: u32 = 0;
    // SAFETY: `pipe_handle` is a connected server named pipe handle.
    if unsafe { GetNamedPipeClientProcessId(pipe_handle, &mut client_pid) } == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `OpenProcess` opens the connected client with `PROCESS_DUP_HANDLE` access.
    let client_proc_raw = unsafe { OpenProcess(PROCESS_DUP_HANDLE, FALSE, client_pid) };
    if client_proc_raw.is_null() {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }
    // SAFETY: `client_proc_raw` was returned by `OpenProcess`.
    let client_proc = unsafe { OwnedHandle::from_raw_handle(client_proc_raw) };

    let mut dup_for_client: HANDLE = std::ptr::null_mut();
    // SAFETY: Duplicating `shm_handle` from the server process into `client_proc`'s handle table.
    let dup_ok = unsafe {
        DuplicateHandle(
            GetCurrentProcess(),
            shm_handle,
            client_proc.as_raw_handle(),
            &mut dup_for_client,
            0,
            FALSE,
            DUPLICATE_SAME_ACCESS,
        )
    };
    if dup_ok == 0 {
        return Err(AttachError::Io(std::io::Error::last_os_error()));
    }

    let mut ack = [0u8; 18];
    ack[0] = ACK_STATUS_OK;
    ack[1] = 0;
    ack[2..10].copy_from_slice(&shm_size.to_le_bytes());
    ack[10..18].copy_from_slice(&(dup_for_client as usize as u64).to_le_bytes());

    if let Err(err) = write_all_overlapped(
        pipe_handle,
        io_event.as_raw_handle(),
        stop_raw,
        &ack,
        deadline,
        "timed out writing attach handshake response",
    ) {
        // SAFETY: `client_proc` is open with `PROCESS_DUP_HANDLE` and `dup_for_client` was
        // just duplicated into `client_proc`; close it remotely so it cannot leak.
        unsafe {
            let _ = DuplicateHandle(
                client_proc.as_raw_handle(),
                dup_for_client,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                0,
                FALSE,
                DUPLICATE_CLOSE_SOURCE,
            );
        }
        return Err(err);
    }
    wait_pipe_client_eof(pipe_handle, io_event.as_raw_handle(), stop_raw, deadline);
    Ok(())
}

impl BrokerAttachServer {
    /// Validate permissions, bind a `0600` Unix domain socket, and hold an `FD_CLOEXEC` duplicate
    /// of `shm_fd`.
    #[cfg(unix)]
    pub fn bind(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        shm_fd: RawFd,
        shm_size: usize,
    ) -> Result<Self, AttachError> {
        let path = socket_path.as_ref().to_path_buf();
        let redacted = RedactedSecret::new(secret.to_vec())?;
        check_parent_dir_security(&path)?;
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
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        Ok(Self {
            socket_path: path,
            listener,
            shm_fd: owned_fd,
            shm_size: effective_size,
            secret: redacted,
        })
    }

    #[cfg(windows)]
    #[allow(
        clippy::not_unsafe_ptr_arg_deref,
        reason = "RawHandle is *mut c_void on Windows; callers pass an open file-mapping handle"
    )]
    pub fn bind(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        shm_handle: RawHandle,
        shm_size: usize,
    ) -> Result<Self, AttachError> {
        use windows_sys::Win32::Foundation::{
            DUPLICATE_SAME_ACCESS, DuplicateHandle, FALSE, HANDLE, INVALID_HANDLE_VALUE,
        };
        use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, PIPE_ACCESS_DUPLEX,
        };
        use windows_sys::Win32::System::Memory::{
            FILE_MAP_READ, MEMORY_BASIC_INFORMATION, MapViewOfFile, UnmapViewOfFile, VirtualQuery,
        };
        use windows_sys::Win32::System::Pipes::{
            CreateNamedPipeW, PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE,
            PIPE_WAIT,
        };
        use windows_sys::Win32::System::Threading::GetCurrentProcess;

        let path = socket_path.as_ref().to_path_buf();
        let redacted = RedactedSecret::new(secret.to_vec())?;
        if shm_handle.is_null() || shm_handle == INVALID_HANDLE_VALUE {
            return Err(AttachError::Io(std::io::Error::from(
                ErrorKind::InvalidInput,
            )));
        }

        let sd = build_current_user_dacl()?;
        let sa = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd.0,
            bInheritHandle: FALSE,
        };

        let mut dup_raw: HANDLE = std::ptr::null_mut();
        // SAFETY: `shm_handle` is a caller-supplied open handle duplicated within the current process.
        if unsafe {
            let cur_proc = GetCurrentProcess();
            DuplicateHandle(
                cur_proc,
                shm_handle,
                cur_proc,
                &mut dup_raw,
                0,
                FALSE,
                DUPLICATE_SAME_ACCESS,
            )
        } == 0
        {
            return Err(AttachError::Io(std::io::Error::last_os_error()));
        }
        // SAFETY: `dup_raw` was just produced by `DuplicateHandle`.
        let owned_shm = unsafe { OwnedHandle::from_raw_handle(dup_raw) };

        let effective_size = if shm_size > 0 {
            shm_size as u64
        } else {
            // SAFETY: Mapping `owned_shm` read-only to inspect its virtual region size via `VirtualQuery`.
            let view = unsafe { MapViewOfFile(owned_shm.as_raw_handle(), FILE_MAP_READ, 0, 0, 0) };
            if view.Value.is_null() {
                0
            } else {
                // SAFETY: `MEMORY_BASIC_INFORMATION` is POD valid when zero-initialized.
                let mut info: MEMORY_BASIC_INFORMATION = unsafe { std::mem::zeroed() };
                // SAFETY: `view.Value` is a live mapped view address.
                let queried = unsafe {
                    VirtualQuery(
                        view.Value,
                        &mut info,
                        std::mem::size_of::<MEMORY_BASIC_INFORMATION>(),
                    )
                };
                // SAFETY: `view` was mapped above and is unmapped immediately.
                unsafe {
                    let _ = UnmapViewOfFile(view);
                }
                if queried != 0 {
                    info.RegionSize as u64
                } else {
                    0
                }
            }
        };

        let pipe_name = derive_pipe_name(&path);
        // SAFETY: `pipe_name` is NUL-terminated UTF-16 and `sa` points to a valid `SECURITY_ATTRIBUTES`.
        let pipe_raw = unsafe {
            CreateNamedPipeW(
                pipe_name.as_ptr(),
                PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED | FILE_FLAG_FIRST_PIPE_INSTANCE,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                4096,
                4096,
                5000,
                &sa,
            )
        };
        if pipe_raw == INVALID_HANDLE_VALUE {
            return Err(AttachError::Io(std::io::Error::last_os_error()));
        }
        // SAFETY: `pipe_raw` is a newly created valid named pipe handle.
        let pipe_handle = unsafe { OwnedHandle::from_raw_handle(pipe_raw) };
        let stop_event = Arc::new(create_manual_reset_event()?);

        Ok(Self {
            socket_path: path,
            pipe_handle,
            shm_handle: owned_shm,
            stop_event,
            shm_size: effective_size,
            secret: redacted,
        })
    }

    #[cfg(not(any(unix, windows)))]
    pub fn bind(
        _socket_path: impl AsRef<Path>,
        _secret: &[u8],
        _shm_fd: i32,
        _shm_size: usize,
    ) -> Result<Self, AttachError> {
        Err(AttachError::UnsupportedPlatform)
    }

    /// Return the filesystem path of the listening Unix domain socket (or Windows pipe key path).
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Accept and authenticate a single client connection within `timeout`, delivering `shm_fd`.
    #[cfg(unix)]
    pub fn serve_one(&self, timeout: Duration) -> Result<(), AttachError> {
        validate_timeout(timeout)?;
        let stream = self.accept_with_timeout(timeout)?;
        handle_client_connection(
            stream,
            &self.secret,
            self.shm_fd.as_raw_fd(),
            self.shm_size,
            timeout,
            None,
        )
    }

    #[cfg(windows)]
    pub fn serve_one(&self, timeout: Duration) -> Result<(), AttachError> {
        validate_timeout(timeout)?;
        let deadline = Instant::now() + timeout;
        let connect_event = create_manual_reset_event()?;
        let connected = connect_named_pipe_overlapped(
            self.pipe_handle.as_raw_handle(),
            connect_event.as_raw_handle(),
            self.stop_event.as_raw_handle(),
            Some(deadline),
        )?;
        if !connected {
            return Err(AttachError::Timeout("attach server stopping".to_string()));
        }
        let _guard = PipeConnectionGuard(self.pipe_handle.as_raw_handle());
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(AttachError::Timeout(
                "timed out before reading attach handshake".to_string(),
            ));
        }
        handle_win_client_connection(
            self.pipe_handle.as_raw_handle(),
            &self.secret,
            self.shm_handle.as_raw_handle(),
            self.shm_size,
            rem,
            &self.stop_event,
        )
    }

    #[cfg(not(any(unix, windows)))]
    pub fn serve_one(&self, _timeout: Duration) -> Result<(), AttachError> {
        Err(AttachError::UnsupportedPlatform)
    }

    #[cfg(unix)]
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
    #[cfg(unix)]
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

    #[cfg(windows)]
    pub fn start_background(self) -> Result<AttachServerHandle, AttachError> {
        use windows_sys::Win32::Foundation::WAIT_OBJECT_0;
        use windows_sys::Win32::System::Threading::WaitForSingleObject;

        let stop_event = Arc::clone(&self.stop_event);
        #[cfg(test)]
        let accepted_count = Arc::new(AtomicUsize::new(0));
        #[cfg(test)]
        let accepted_worker = Arc::clone(&accepted_count);
        let socket_path = self.socket_path.clone();
        let connect_event = create_manual_reset_event()?;

        let handle = std::thread::Builder::new()
            .name("vtb-broker-pipe".to_string())
            .spawn(move || {
                loop {
                    // SAFETY: `self.stop_event` is an open Event handle.
                    if unsafe { WaitForSingleObject(self.stop_event.as_raw_handle(), 0) }
                        == WAIT_OBJECT_0
                    {
                        break;
                    }
                    match connect_named_pipe_overlapped(
                        self.pipe_handle.as_raw_handle(),
                        connect_event.as_raw_handle(),
                        self.stop_event.as_raw_handle(),
                        None,
                    ) {
                        Ok(true) => {
                            #[cfg(test)]
                            accepted_worker.fetch_add(1, Ordering::Release);
                            let _guard = PipeConnectionGuard(self.pipe_handle.as_raw_handle());
                            let _ = handle_win_client_connection(
                                self.pipe_handle.as_raw_handle(),
                                &self.secret,
                                self.shm_handle.as_raw_handle(),
                                self.shm_size,
                                Duration::from_secs(5),
                                &self.stop_event,
                            );
                        }
                        Ok(false) => break,
                        Err(_) => {
                            // SAFETY: `self.stop_event` is an open Event handle.
                            if unsafe { WaitForSingleObject(self.stop_event.as_raw_handle(), 0) }
                                == WAIT_OBJECT_0
                            {
                                break;
                            }
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    }
                }
            })?;

        Ok(AttachServerHandle {
            socket_path,
            stop_event,
            #[cfg(test)]
            accepted_count,
            thread: Mutex::new(Some(handle)),
        })
    }

    #[cfg(not(any(unix, windows)))]
    pub fn start_background(self) -> Result<AttachServerHandle, AttachError> {
        Err(AttachError::UnsupportedPlatform)
    }
}

/// Lifecycle handle for a background [`BrokerAttachServer`].
#[derive(Debug)]
pub struct AttachServerHandle {
    socket_path: PathBuf,
    #[cfg(unix)]
    stop_flag: Arc<AtomicBool>,
    #[cfg(windows)]
    stop_event: Arc<OwnedHandle>,
    #[cfg(all(any(unix, windows), test))]
    accepted_count: Arc<AtomicUsize>,
    #[cfg(any(unix, windows))]
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl AttachServerHandle {
    /// Return the listening Unix domain socket path (or Windows pipe key path).
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Stop the accept loop thread and clean up server resources.
    pub fn stop(&self) {
        #[cfg(unix)]
        {
            self.stop_flag.store(true, Ordering::Release);
            if let Some(handle) = self
                .thread
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                let _ = handle.join();
            }
            let _ = std::fs::remove_file(&self.socket_path);
        }
        #[cfg(windows)]
        {
            // SAFETY: `self.stop_event` is an open Win32 Event handle.
            unsafe {
                let _ = windows_sys::Win32::System::Threading::SetEvent(
                    self.stop_event.as_raw_handle(),
                );
            }
            if let Some(handle) = self
                .thread
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for AttachServerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Client for authenticating to [`BrokerAttachServer`] and receiving the SHM descriptor.
pub struct BrokerAttachClient;

impl BrokerAttachClient {
    /// Verify local socket directory and socket permissions before connecting, authenticate peer
    /// UID + constant-time secret, and return `(OwnedFd, shm_size)`.
    #[cfg(unix)]
    pub fn attach(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        timeout: Duration,
    ) -> Result<(OwnedFd, usize), AttachError> {
        validate_timeout(timeout)?;
        let redacted = RedactedSecret::new(secret.to_vec())?;
        let path = socket_path.as_ref();
        check_socket_security(path)?;

        let mut stream = UnixStream::connect(path)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        verify_peer_uid(&stream)?;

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
            return Err(AttachError::Io(err));
        }

        recv_ack_and_fd(&stream)
    }

    #[cfg(windows)]
    pub fn attach(
        socket_path: impl AsRef<Path>,
        secret: &[u8],
        timeout: Duration,
    ) -> Result<(OwnedHandle, usize), AttachError> {
        use windows_sys::Win32::Foundation::{
            ERROR_PIPE_BUSY, ERROR_SEM_TIMEOUT, GENERIC_READ, GENERIC_WRITE, GetLastError,
            INVALID_HANDLE_VALUE,
        };
        use windows_sys::Win32::Storage::FileSystem::{
            CreateFileW, FILE_FLAG_OVERLAPPED, OPEN_EXISTING, SECURITY_ANONYMOUS,
            SECURITY_SQOS_PRESENT,
        };
        use windows_sys::Win32::System::Pipes::WaitNamedPipeW;

        validate_timeout(timeout)?;
        let redacted = RedactedSecret::new(secret.to_vec())?;
        let pipe_name = derive_pipe_name(socket_path.as_ref());
        let deadline = Instant::now() + timeout;

        let pipe_handle = loop {
            // SAFETY: `pipe_name` is a NUL-terminated UTF-16 pipe name.
            let raw = unsafe {
                CreateFileW(
                    pipe_name.as_ptr(),
                    GENERIC_READ | GENERIC_WRITE,
                    0,
                    std::ptr::null(),
                    OPEN_EXISTING,
                    FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_ANONYMOUS,
                    std::ptr::null_mut(),
                )
            };
            if raw != INVALID_HANDLE_VALUE {
                // SAFETY: `raw` is a newly opened named pipe handle.
                break unsafe { OwnedHandle::from_raw_handle(raw) };
            }
            // SAFETY: `GetLastError` reads the calling thread's last-error value.
            let err = unsafe { GetLastError() };
            if err == ERROR_PIPE_BUSY {
                let now = Instant::now();
                if now >= deadline {
                    return Err(AttachError::Timeout(
                        "timed out waiting for busy broker named pipe".to_string(),
                    ));
                }
                let rem_ms = deadline
                    .saturating_duration_since(now)
                    .as_millis()
                    .clamp(1, (u32::MAX - 1) as u128) as u32;
                // SAFETY: `pipe_name` is a NUL-terminated UTF-16 pipe name.
                if unsafe { WaitNamedPipeW(pipe_name.as_ptr(), rem_ms) } == 0 {
                    // SAFETY: `GetLastError` reads the calling thread's last-error value.
                    let wait_err = unsafe { GetLastError() };
                    if wait_err == ERROR_SEM_TIMEOUT {
                        return Err(AttachError::Timeout(
                            "timed out waiting for busy broker named pipe".to_string(),
                        ));
                    }
                    return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                        wait_err as i32,
                    )));
                }
                continue;
            }
            return Err(AttachError::Io(std::io::Error::from_raw_os_error(
                err as i32,
            )));
        };

        let io_event = create_manual_reset_event()?;
        verify_win_pipe_owner(pipe_handle.as_raw_handle())?;
        let mut frame = Vec::with_capacity(8 + redacted.bytes.len());
        frame.extend_from_slice(&HANDSHAKE_MAGIC);
        frame.extend_from_slice(&HANDSHAKE_VERSION.to_le_bytes());
        frame.extend_from_slice(&(redacted.bytes.len() as u16).to_le_bytes());
        frame.extend_from_slice(&redacted.bytes);

        write_all_overlapped(
            pipe_handle.as_raw_handle(),
            io_event.as_raw_handle(),
            None,
            &frame,
            deadline,
            "timed out sending attach handshake",
        )?;

        let mut payload = [0u8; 18];
        let mut offset = 0usize;
        while offset < payload.len() {
            let n = read_some_overlapped(
                pipe_handle.as_raw_handle(),
                io_event.as_raw_handle(),
                None,
                &mut payload[offset..],
                deadline,
                "timed out receiving attach response frame",
            )?;
            if n == 0 {
                if offset >= 1 && payload[0] != ACK_STATUS_OK {
                    return Err(AttachError::AuthFailed("attach secret verification failed"));
                }
                return Err(AttachError::Protocol(format!(
                    "truncated attach response frame after {offset} of {} bytes",
                    payload.len()
                )));
            }
            offset += n;
            if offset >= 1 && payload[0] != ACK_STATUS_OK {
                return Err(AttachError::AuthFailed("attach secret verification failed"));
            }
        }

        let shm_size_u64 = u64::from_le_bytes(payload[2..10].try_into().expect("8-byte slice"));
        let shm_size = usize::try_from(shm_size_u64)
            .map_err(|_| AttachError::Protocol("SHM size overflows usize".to_string()))?;
        let raw_handle_u64 = u64::from_le_bytes(payload[10..18].try_into().expect("8-byte slice"));
        let raw_handle_usize = usize::try_from(raw_handle_u64)
            .map_err(|_| AttachError::Protocol("SHM handle overflows usize".to_string()))?;
        let raw_handle = raw_handle_usize as RawHandle;
        if raw_handle.is_null() || raw_handle == INVALID_HANDLE_VALUE {
            return Err(AttachError::Protocol(
                "server response contained invalid SHM handle".to_string(),
            ));
        }
        // SAFETY: `raw_handle` was duplicated into this process by `BrokerAttachServer`.
        let owned = unsafe { OwnedHandle::from_raw_handle(raw_handle) };
        Ok((owned, shm_size))
    }

    #[cfg(not(any(unix, windows)))]
    pub fn attach(
        _socket_path: impl AsRef<Path>,
        _secret: &[u8],
        _timeout: Duration,
    ) -> Result<(i32, usize), AttachError> {
        Err(AttachError::UnsupportedPlatform)
    }

    /// Extract the raw file descriptor after successful UNIX `attach`.
    #[cfg(unix)]
    #[must_use]
    pub fn into_raw_fd(owned: OwnedFd) -> RawFd {
        owned.into_raw_fd()
    }

    /// Extract the raw OS handle after successful Windows `attach`.
    #[cfg(windows)]
    #[must_use]
    pub fn into_raw_handle(owned: OwnedHandle) -> RawHandle {
        owned.into_raw_handle()
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn recv_ack_and_fd_rejects_multiple_fds_and_closes_all() {
        let (server, client) = UnixStream::pair().expect("unix stream pair");
        let mut pipe_fds: [RawFd; 2] = [-1; 2];
        // SAFETY: `pipe_fds` points to 2 writable `RawFd` slots.
        assert_eq!(unsafe { libc::pipe(pipe_fds.as_mut_ptr()) }, 0);
        // SAFETY: Both pipe descriptors were created cleanly by `libc::pipe`.
        let (read_fd, write_fd) = unsafe {
            (
                OwnedFd::from_raw_fd(pipe_fds[0]),
                OwnedFd::from_raw_fd(pipe_fds[1]),
            )
        };

        let mut payload = [0u8; 10];
        payload[0] = ACK_STATUS_OK;
        payload[2..10].copy_from_slice(&4096u64.to_le_bytes());

        let mut iov = libc::iovec {
            iov_base: payload.as_mut_ptr().cast::<libc::c_void>(),
            iov_len: payload.len(),
        };

        #[repr(C)]
        union CmsgSpace {
            hdr: libc::cmsghdr,
            buf: [u8; 128],
        }
        let mut cmsg_space = CmsgSpace { buf: [0u8; 128] };
        let two_fds = [write_fd.as_raw_fd(), write_fd.as_raw_fd()];
        let data_bytes = std::mem::size_of_val(&two_fds) as u32;
        // SAFETY: Evaluating `CMSG_SPACE` for two `RawFd` entries.
        let needed = unsafe { libc::CMSG_SPACE(data_bytes) } as usize;

        // SAFETY: Initializing `msghdr` with `iov` and `cmsg_space`.
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        // SAFETY: Control buffer matches `needed` bytes.
        msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() }.cast::<libc::c_void>();
        msg.msg_controllen = needed as _;

        // SAFETY: Populating one `SCM_RIGHTS` header carrying two FDs.
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            assert!(!cmsg.is_null());
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(data_bytes) as _;
            std::ptr::copy_nonoverlapping(
                two_fds.as_ptr().cast::<u8>(),
                libc::CMSG_DATA(cmsg),
                data_bytes as usize,
            );
        }

        // SAFETY: `server` and `msg` are valid.
        assert_eq!(unsafe { libc::sendmsg(server.as_raw_fd(), &msg, 0) }, 10);
        drop(write_fd);

        let err = recv_ack_and_fd(&client).expect_err("extra FDs must be rejected");
        assert!(matches!(err, AttachError::Protocol(_)));

        // SAFETY: `read_fd` is owned exclusively by this test.
        let mut pipe_reader = std::fs::File::from(read_fd);
        let mut probe = [0u8; 1];
        let n = pipe_reader.read(&mut probe).expect("read pipe EOF");
        assert_eq!(n, 0, "all received extra FDs must be closed on error");
    }

    #[test]
    fn recv_ack_and_fd_reassembles_split_ack_payload() {
        let (server, client) = UnixStream::pair().expect("unix stream pair");
        let shm = crate::shm::ShmRegion::create(4096).expect("anon shm");
        let raw_fd = shm.handle().expect("shm handle");

        let mut head = [0u8; 4];
        head[0] = ACK_STATUS_OK;
        let full_size = 8192u64.to_le_bytes();
        head[2..4].copy_from_slice(&full_size[0..2]);

        let mut iov = libc::iovec {
            iov_base: head.as_mut_ptr().cast::<libc::c_void>(),
            iov_len: head.len(),
        };
        #[repr(C)]
        union CmsgSpace {
            hdr: libc::cmsghdr,
            buf: [u8; 128],
        }
        let mut cmsg_space = CmsgSpace { buf: [0u8; 128] };
        let data_bytes = std::mem::size_of::<RawFd>() as u32;
        // SAFETY: Evaluating `CMSG_SPACE` for one `RawFd`.
        let needed = unsafe { libc::CMSG_SPACE(data_bytes) } as usize;
        // SAFETY: Zeroed `msghdr`.
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        // SAFETY: Control buffer aligned to `cmsghdr`.
        msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() }.cast::<libc::c_void>();
        msg.msg_controllen = needed as _;
        // SAFETY: Writing single `SCM_RIGHTS` FD.
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(data_bytes) as _;
            std::ptr::copy_nonoverlapping(
                (&raw_fd as *const RawFd).cast::<u8>(),
                libc::CMSG_DATA(cmsg),
                std::mem::size_of::<RawFd>(),
            );
            assert_eq!(libc::sendmsg(server.as_raw_fd(), &msg, 0), 4);
        }
        (&server).write_all(&full_size[2..]).expect("tail write");

        let (_fd, size) = recv_ack_and_fd(&client).expect("split ack reassembly");
        assert_eq!(size, 8192);
    }

    #[test]
    fn zero_timeout_returns_timeout_and_stop_interrupts_stalled_client() {
        let dir = format!("/tmp/vtb-att-unit-{}", std::process::id());
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create dir");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).expect("chmod dir");
        let sock = PathBuf::from(&dir).join("broker.sock");
        let shm = crate::shm::ShmRegion::create(4096).expect("anon shm");
        let server =
            BrokerAttachServer::bind(&sock, b"unit-secret", shm.handle().unwrap(), 4096).unwrap();

        let err = BrokerAttachClient::attach(&sock, b"unit-secret", Duration::ZERO).unwrap_err();
        assert!(matches!(err, AttachError::Timeout(_)));

        let handle = server.start_background().expect("start background");
        let stalled_client = UnixStream::connect(&sock).expect("connect stalled client");
        let accept_wait = Instant::now();
        while handle.accepted_count.load(Ordering::Acquire) == 0 {
            assert!(
                accept_wait.elapsed() < Duration::from_secs(1),
                "background server did not accept stalled client within 1s"
            );
            std::thread::yield_now();
        }

        let start = Instant::now();
        handle.stop();
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "stop() stalled waiting on idle client: {:?}",
            start.elapsed()
        );
        drop(stalled_client);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    #[test]
    fn derive_pipe_name_preserves_pipe_prefix_and_hashes_paths() {
        let verbatim = derive_pipe_name(Path::new(r"\\.\pipe\custom-vtb"));
        let decoded = String::from_utf16_lossy(&verbatim[..verbatim.len() - 1]);
        assert_eq!(decoded, r"\\.\pipe\custom-vtb");

        let path = Path::new(r"C:\Temp\vertebra\broker.sock");
        let hashed = derive_pipe_name(path);
        let hashed_str = String::from_utf16_lossy(&hashed[..hashed.len() - 1]);
        let expected_hash = crate::broker::stable_hash64(path.to_string_lossy().as_bytes());
        assert_eq!(
            hashed_str,
            format!(r"\\.\pipe\vtb-attach-{expected_hash:016x}")
        );
    }

    #[test]
    fn windows_named_pipe_attach_roundtrip_and_secret_redaction() {
        let pid = std::process::id();
        let pipe_path = PathBuf::from(format!(r"\\.\pipe\vtb-attach-unit-ok-{pid}"));
        let mut shm = crate::shm::ShmRegion::create(4096).expect("create windows shm");
        // SAFETY: `shm` is newly created and exclusively owned here for initialization.
        unsafe {
            shm.as_mut_slice()[..12].copy_from_slice(b"vtb-win-pipe");
        }

        let secret = b"test-token-placeholder";
        let server = BrokerAttachServer::bind(&pipe_path, secret, shm.handle().unwrap(), 4096)
            .expect("bind named pipe server");
        let debug_repr = format!("{server:?}");
        assert!(debug_repr.contains("[REDACTED]"));
        assert!(!debug_repr.contains("test-token-placeholder"));

        let handle = server.start_background().expect("start background");

        let wrong_err =
            BrokerAttachClient::attach(&pipe_path, b"wrong-token", Duration::from_secs(2))
                .expect_err("wrong secret must fail");
        assert!(matches!(wrong_err, AttachError::AuthFailed(_)));
        assert!(!format!("{wrong_err}").contains("test-token-placeholder"));

        let (owned, recv_size) =
            BrokerAttachClient::attach(&pipe_path, secret, Duration::from_secs(2))
                .expect("named pipe attach");
        assert_eq!(recv_size, 4096);
        let raw_handle = BrokerAttachClient::into_raw_handle(owned);
        let mapped = crate::shm::ShmRegion::from_fd(raw_handle, recv_size).expect("from_fd");
        // SAFETY: `mapped` maps `recv_size` bytes with no concurrent writes after attach completes.
        unsafe {
            assert_eq!(&mapped.as_slice()[..12], b"vtb-win-pipe");
        }

        handle.stop();
    }

    #[test]
    fn windows_zero_timeout_and_stop_interrupts_stalled_client() {
        use windows_sys::Win32::Foundation::{GENERIC_READ, GENERIC_WRITE, INVALID_HANDLE_VALUE};
        use windows_sys::Win32::Storage::FileSystem::{
            CreateFileW, FILE_FLAG_OVERLAPPED, OPEN_EXISTING,
        };

        let pid = std::process::id();
        let pipe_path = PathBuf::from(format!(r"\\.\pipe\vtb-attach-unit-stop-{pid}"));
        let shm = crate::shm::ShmRegion::create(4096).expect("create windows shm");
        let server = BrokerAttachServer::bind(
            &pipe_path,
            b"test-token-placeholder",
            shm.handle().unwrap(),
            4096,
        )
        .expect("bind named pipe server");

        let err = BrokerAttachClient::attach(&pipe_path, b"test-token-placeholder", Duration::ZERO)
            .expect_err("zero timeout must fail");
        assert!(matches!(err, AttachError::Timeout(_)));

        let handle = server.start_background().expect("start background");
        let pipe_wide = derive_pipe_name(&pipe_path);
        // SAFETY: `pipe_wide` is a NUL-terminated UTF-16 pipe name for the running test server.
        let raw_client = unsafe {
            CreateFileW(
                pipe_wide.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                0,
                std::ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_OVERLAPPED,
                std::ptr::null_mut(),
            )
        };
        assert_ne!(raw_client, INVALID_HANDLE_VALUE, "stalled client connect");
        // SAFETY: `raw_client` is a valid opened pipe handle owned by this test.
        let stalled_client = unsafe { OwnedHandle::from_raw_handle(raw_client) };

        let accept_wait = Instant::now();
        while handle.accepted_count.load(Ordering::Acquire) == 0 {
            assert!(
                accept_wait.elapsed() < Duration::from_secs(1),
                "background server did not accept stalled client within 1s"
            );
            std::thread::yield_now();
        }

        let start = Instant::now();
        handle.stop();
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "stop() stalled waiting on idle client: {:?}",
            start.elapsed()
        );
        drop(stalled_client);
    }
}
