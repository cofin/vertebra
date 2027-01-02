//! Peer-credential authenticated broker attachment handshake (`SCM_RIGHTS` UDS on Unix,
//! user-SID Named Pipes with `DuplicateHandle` on Windows).

#[cfg(test)]
mod tests;
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

use std::fmt;
#[cfg(unix)]
use std::os::fd::{IntoRawFd, OwnedFd, RawFd};
#[cfg(unix)]
use std::os::unix::net::UnixListener;
#[cfg(windows)]
use std::os::windows::io::{AsRawHandle, IntoRawHandle, OwnedHandle, RawHandle};
use std::path::{Path, PathBuf};
#[cfg(all(any(unix, windows), test))]
use std::sync::atomic::AtomicUsize;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(any(unix, windows))]
use std::sync::{Arc, Mutex};
#[cfg(any(unix, windows))]
use std::thread::JoinHandle;
use std::time::Duration;

#[cfg(any(unix, windows))]
use sha2::{Digest, Sha256};

pub use crate::shm::PeerAuthPolicy;

#[cfg(unix)]
pub(crate) use unix::{
    SecurityCheckRole, authorize_peer_creds, check_parent_dir_security_with_policy,
    check_socket_security_with_policy, current_uid, query_peer_creds, read_exact_interruptible,
    validate_policy_non_empty,
};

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
pub(crate) fn validate_timeout(timeout: Duration) -> Result<(), AttachError> {
    if timeout.is_zero() {
        return Err(AttachError::Timeout(
            "attach timeout must be positive".to_string(),
        ));
    }
    Ok(())
}

#[cfg(any(unix, windows))]
const HANDSHAKE_MAGIC: [u8; 4] = *b"VTBA";
#[cfg(any(unix, windows))]
const HANDSHAKE_VERSION: u16 = 1;
#[cfg(any(unix, windows))]
pub(crate) const MAX_SECRET_BYTES: usize = 256;
#[cfg(any(unix, windows))]
pub(crate) const ACK_STATUS_OK: u8 = 0;
#[cfg(any(unix, windows))]
pub(crate) const ACK_STATUS_REJECTED: u8 = 1;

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
pub(crate) struct RedactedSecret {
    pub(crate) bytes: Vec<u8>,
}

#[cfg(any(unix, windows))]
impl fmt::Debug for RedactedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

#[cfg(any(unix, windows))]
impl RedactedSecret {
    pub(crate) fn new(secret: Vec<u8>) -> Result<Self, AttachError> {
        if secret.is_empty() || secret.len() > MAX_SECRET_BYTES {
            return Err(AttachError::AuthFailed(
                "attach secret length must be in 1..=256 bytes",
            ));
        }
        Ok(Self { bytes: secret })
    }

    pub(crate) fn matches_constant_time(&self, candidate: &[u8]) -> bool {
        let expected_hash = Sha256::digest(&self.bytes);
        let candidate_hash = Sha256::digest(candidate);
        let mut diff = u8::from(self.bytes.len() != candidate.len());
        for (a, b) in expected_hash.iter().zip(candidate_hash.iter()) {
            diff |= std::hint::black_box(a ^ b);
        }
        std::hint::black_box(diff) == 0
    }
}

/// Authenticated broker attachment server (`SCM_RIGHTS` UDS on Unix, Named Pipe on Windows).
pub struct BrokerAttachServer {
    socket_path: PathBuf,
    #[cfg(unix)]
    listener: UnixListener,
    #[cfg(unix)]
    shm_fd: OwnedFd,
    #[cfg(unix)]
    policy: PeerAuthPolicy,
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
        #[cfg(unix)]
        s.field("policy", &self.policy);
        #[cfg(any(unix, windows))]
        s.field("secret", &self.secret);
        s.finish()
    }
}

impl BrokerAttachServer {
    #[cfg(not(any(unix, windows)))]
    pub fn bind(
        _socket_path: impl AsRef<Path>,
        _secret: &[u8],
        _shm_fd: i32,
        _shm_size: usize,
    ) -> Result<Self, AttachError> {
        Err(AttachError::UnsupportedPlatform)
    }

    #[cfg(not(any(unix, windows)))]
    pub fn bind_with_policy(
        _socket_path: impl AsRef<Path>,
        _secret: &[u8],
        _shm_fd: i32,
        _shm_size: usize,
        _policy: PeerAuthPolicy,
    ) -> Result<Self, AttachError> {
        Err(AttachError::UnsupportedPlatform)
    }

    /// Return the filesystem path of the listening Unix domain socket (or Windows pipe key path).
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    #[cfg(not(any(unix, windows)))]
    pub fn serve_one(&self, _timeout: Duration) -> Result<(), AttachError> {
        Err(AttachError::UnsupportedPlatform)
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
    #[cfg(not(any(unix, windows)))]
    pub fn attach(
        _socket_path: impl AsRef<Path>,
        _secret: &[u8],
        _timeout: Duration,
    ) -> Result<(i32, usize), AttachError> {
        Err(AttachError::UnsupportedPlatform)
    }

    #[cfg(not(any(unix, windows)))]
    pub fn attach_with_policy(
        _socket_path: impl AsRef<Path>,
        _secret: &[u8],
        _policy: PeerAuthPolicy,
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
