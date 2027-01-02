//! Cross-process DBRPC / Arrow-stream SPSC ring endpoint over Unix domain sockets and `SCM_RIGHTS`.
//!
//! Authenticates peers via [`PeerAuthPolicy`] (`SO_PEERCRED` / `getpeereid`) and a constant-time
//! shared secret before allocating per-session command and stream [`SpscRing`] regions (using
//! [`ShmRegion::create_anonymous_or_spill`]) and transferring both descriptors atomically via
//! `SCM_RIGHTS`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::broker_attach::{AttachError, PeerAuthPolicy};
#[cfg(any(unix, test))]
use crate::buffer::{ChannelMode, RingLayout, SlotHeader};
use crate::channel::{ChannelError, SpscRing};
use crate::dbrpc::{DBRPC_HEADER_SIZE, DbRpcError, DbRpcHeader};
use crate::shm::ShmError;

/// Handshake magic prefixing every DBRPC endpoint connection (`b"VTDR"`).
pub const DBRPC_ENDPOINT_MAGIC: [u8; 4] = *b"VTDR";

/// Active DBRPC endpoint handshake version.
pub const DBRPC_ENDPOINT_VERSION: u16 = 1;

/// Fixed byte width of an encoded [`DbRpcStreamFrameHeader`] in little-endian layout.
pub const DBRPC_STREAM_FRAME_HEADER_SIZE: usize = 24;

/// Stream frame flag indicating an Arrow IPC `Schema` message payload.
pub const DBRPC_FRAME_SCHEMA: u32 = 1 << 0;

/// Stream frame flag indicating an Arrow IPC `RecordBatch` payload.
pub const DBRPC_FRAME_ARROW_BATCH: u32 = 1 << 1;

/// Stream frame flag indicating an inline non-Arrow payload.
pub const DBRPC_FRAME_INLINE: u32 = 1 << 2;

/// Stream frame flag indicating clean end-of-stream (`EOS`).
pub const DBRPC_FRAME_EOS: u32 = 1 << 3;

/// Stream frame flag indicating a UTF-8 error message payload.
pub const DBRPC_FRAME_ERROR: u32 = 1 << 4;

/// Fixed 24-byte little-endian header prefixing every DBRPC stream ring slot payload.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbRpcStreamFrameHeader {
    pub request_id: u64,
    pub seq: u64,
    pub flags: u32,
    pub payload_len: u32,
}

const _: () = {
    assert!(core::mem::size_of::<DbRpcStreamFrameHeader>() == DBRPC_STREAM_FRAME_HEADER_SIZE);
};

impl DbRpcStreamFrameHeader {
    /// Serialize this stream frame header into 24 little-endian bytes.
    #[must_use]
    pub fn encode(&self) -> [u8; DBRPC_STREAM_FRAME_HEADER_SIZE] {
        let mut out = [0u8; DBRPC_STREAM_FRAME_HEADER_SIZE];
        out[0..8].copy_from_slice(&self.request_id.to_le_bytes());
        out[8..16].copy_from_slice(&self.seq.to_le_bytes());
        out[16..20].copy_from_slice(&self.flags.to_le_bytes());
        out[20..24].copy_from_slice(&self.payload_len.to_le_bytes());
        out
    }

    /// Decode a 24-byte little-endian [`DbRpcStreamFrameHeader`] from `src`.
    pub fn decode(src: &[u8]) -> Result<Self, DbRpcEndpointError> {
        if src.len() < DBRPC_STREAM_FRAME_HEADER_SIZE {
            return Err(DbRpcEndpointError::Protocol(format!(
                "truncated stream frame header: expected {} bytes, got {}",
                DBRPC_STREAM_FRAME_HEADER_SIZE,
                src.len()
            )));
        }
        let request_id = u64::from_le_bytes(src[0..8].try_into().expect("8-byte slice"));
        let seq = u64::from_le_bytes(src[8..16].try_into().expect("8-byte slice"));
        let flags = u32::from_le_bytes(src[16..20].try_into().expect("4-byte slice"));
        let payload_len = u32::from_le_bytes(src[20..24].try_into().expect("4-byte slice"));
        Ok(Self {
            request_id,
            seq,
            flags,
            payload_len,
        })
    }
}

/// Configuration for [`DbRpcEndpointServer`] per-session SPSC rings and peer authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbRpcEndpointConfig {
    pub cmd_slot_size: usize,
    pub cmd_slots: usize,
    pub stream_slot_size: usize,
    pub stream_slots: usize,
    pub policy: PeerAuthPolicy,
    pub headroom_margin: usize,
}

impl Default for DbRpcEndpointConfig {
    fn default() -> Self {
        Self {
            cmd_slot_size: 4096,
            cmd_slots: 16,
            stream_slot_size: 64 * 1024,
            stream_slots: 16,
            policy: PeerAuthPolicy::SameUid,
            headroom_margin: 8 * 1024 * 1024,
        }
    }
}

#[cfg(any(unix, test))]
impl DbRpcEndpointConfig {
    fn validate_layouts(&self) -> Result<(RingLayout, RingLayout), DbRpcEndpointError> {
        let min_cmd = core::mem::size_of::<SlotHeader>() + DBRPC_HEADER_SIZE;
        let min_stream = core::mem::size_of::<SlotHeader>() + DBRPC_STREAM_FRAME_HEADER_SIZE;
        let slot_align = core::mem::align_of::<SlotHeader>();
        if self.cmd_slots < 2
            || !self.cmd_slots.is_power_of_two()
            || self.cmd_slot_size < min_cmd
            || !self.cmd_slot_size.is_multiple_of(slot_align)
        {
            return Err(DbRpcEndpointError::Channel(ChannelError::InvalidLayout));
        }
        if self.stream_slots < 2
            || !self.stream_slots.is_power_of_two()
            || self.stream_slot_size < min_stream
            || !self.stream_slot_size.is_multiple_of(slot_align)
        {
            return Err(DbRpcEndpointError::Channel(ChannelError::InvalidLayout));
        }
        let cmd_layout = RingLayout::try_new(self.cmd_slot_size, self.cmd_slots, ChannelMode::Spsc)
            .ok_or(DbRpcEndpointError::Channel(ChannelError::InvalidLayout))?;
        let stream_layout =
            RingLayout::try_new(self.stream_slot_size, self.stream_slots, ChannelMode::Spsc)
                .ok_or(DbRpcEndpointError::Channel(ChannelError::InvalidLayout))?;
        Ok((cmd_layout, stream_layout))
    }
}

/// Errors returned by the cross-process DBRPC UDS + `SCM_RIGHTS` endpoint.
#[derive(Debug, thiserror::Error)]
pub enum DbRpcEndpointError {
    #[error("broker attach error: {0}")]
    Attach(#[from] AttachError),
    #[error("shared memory error: {0}")]
    Shm(#[from] ShmError),
    #[error("ring channel error: {0}")]
    Channel(#[from] ChannelError),
    #[error("dbrpc header error: {0}")]
    Header(#[from] DbRpcError),
    #[error("dbrpc endpoint protocol error: {0}")]
    Protocol(String),
    #[error("dbrpc endpoint operation timed out")]
    Timeout,
    #[error("cross-process DBRPC UDS endpoint is only supported on Unix platforms")]
    UnsupportedPlatform,
}

/// Authenticated Unix domain socket listener that provisions per-session cross-process DBRPC
/// command and stream [`SpscRing`] pairs over `SCM_RIGHTS`.
pub struct DbRpcEndpointServer {
    socket_path: PathBuf,
    #[cfg(unix)]
    listener: std::os::unix::net::UnixListener,
    #[cfg(unix)]
    secret: crate::broker_attach::RedactedSecret,
    #[cfg(unix)]
    config: DbRpcEndpointConfig,
    #[cfg(unix)]
    cmd_layout: RingLayout,
    #[cfg(unix)]
    stream_layout: RingLayout,
}

impl std::fmt::Debug for DbRpcEndpointServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("DbRpcEndpointServer");
        s.field("socket_path", &self.socket_path);
        #[cfg(unix)]
        {
            s.field("policy", &self.config.policy);
            s.field("secret", &self.secret);
        }
        s.finish()
    }
}

impl DbRpcEndpointServer {
    /// Return the filesystem path of the listening Unix domain socket.
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    #[cfg(not(unix))]
    pub fn bind(
        _socket_path: impl AsRef<Path>,
        _secret: &[u8],
        _config: DbRpcEndpointConfig,
    ) -> Result<Self, DbRpcEndpointError> {
        Err(DbRpcEndpointError::UnsupportedPlatform)
    }

    #[cfg(not(unix))]
    pub fn accept_session(
        &self,
        _timeout: Duration,
    ) -> Result<DbRpcServerSession, DbRpcEndpointError> {
        Err(DbRpcEndpointError::UnsupportedPlatform)
    }
}

impl Drop for DbRpcEndpointServer {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            let _ = std::fs::remove_file(&self.socket_path);
        }
    }
}

/// Client connector for [`DbRpcEndpointServer`].
pub struct DbRpcEndpointClient;

impl DbRpcEndpointClient {
    #[cfg(not(unix))]
    pub fn connect(
        _socket_path: impl AsRef<Path>,
        _secret: &[u8],
        _policy: PeerAuthPolicy,
        _timeout: Duration,
    ) -> Result<DbRpcClientSession, DbRpcEndpointError> {
        Err(DbRpcEndpointError::UnsupportedPlatform)
    }
}

/// Server-side cross-process DBRPC session bound to a `(cmd_ring, stream_ring)` SPSC pair.
#[derive(Debug)]
pub struct DbRpcServerSession {
    cmd_ring: Arc<SpscRing>,
    stream_ring: Arc<SpscRing>,
}

impl DbRpcServerSession {
    /// Receive the next DBRPC request frame from the client within `timeout`, returning `Ok(None)`
    /// on timeout.
    pub fn recv_request(
        &self,
        timeout: Duration,
    ) -> Result<Option<(DbRpcHeader, Vec<u8>)>, DbRpcEndpointError> {
        let mut buf = vec![0u8; self.cmd_ring.payload_capacity()];
        let Some(len) = self.cmd_ring.recv_timeout(&mut buf, timeout)? else {
            return Ok(None);
        };
        if len < DBRPC_HEADER_SIZE {
            return Err(DbRpcEndpointError::Header(DbRpcError::Truncated {
                expected: DBRPC_HEADER_SIZE,
                actual: len,
            }));
        }
        let header = DbRpcHeader::decode(&buf[..DBRPC_HEADER_SIZE])?;
        let payload = buf[DBRPC_HEADER_SIZE..len].to_vec();
        Ok(Some((header, payload)))
    }

    /// Send a framed stream payload (schema, Arrow IPC batch, inline chunk, EOS, or error) over
    /// the bounded stream [`SpscRing`], blocking via futex/ulock under backpressure.
    pub fn send_stream_frame(
        &self,
        header: &DbRpcStreamFrameHeader,
        payload: &[u8],
    ) -> Result<(), DbRpcEndpointError> {
        if header.payload_len as usize != payload.len() {
            return Err(DbRpcEndpointError::Protocol(format!(
                "stream frame header payload_len ({}) does not match slice length ({})",
                header.payload_len,
                payload.len()
            )));
        }
        let total = DBRPC_STREAM_FRAME_HEADER_SIZE
            .checked_add(payload.len())
            .ok_or_else(|| {
                DbRpcEndpointError::Protocol("stream frame total length overflow".to_string())
            })?;
        let cap = self.stream_ring.payload_capacity();
        if total > cap {
            return Err(DbRpcEndpointError::Channel(ChannelError::PayloadTooLarge {
                len: total,
                capacity: cap,
            }));
        }
        let hdr_bytes = header.encode();
        self.stream_ring.send_with(total, header.flags, |slot| {
            slot[..DBRPC_STREAM_FRAME_HEADER_SIZE].copy_from_slice(&hdr_bytes);
            if !payload.is_empty() {
                slot[DBRPC_STREAM_FRAME_HEADER_SIZE..].copy_from_slice(payload);
            }
        })?;
        Ok(())
    }

    /// Send a terminal [`DBRPC_FRAME_EOS`] frame for `request_id` at sequence `seq`.
    pub fn send_eos(&self, request_id: u64, seq: u64) -> Result<(), DbRpcEndpointError> {
        let header = DbRpcStreamFrameHeader {
            request_id,
            seq,
            flags: DBRPC_FRAME_EOS,
            payload_len: 0,
        };
        self.send_stream_frame(&header, &[])
    }

    /// Send a [`DBRPC_FRAME_ERROR`] frame carrying UTF-8 `message` for `request_id` at `seq`.
    pub fn send_error(
        &self,
        request_id: u64,
        seq: u64,
        message: &str,
    ) -> Result<(), DbRpcEndpointError> {
        let bytes = message.as_bytes();
        let payload_len = u32::try_from(bytes.len()).map_err(|_| {
            DbRpcEndpointError::Protocol("error message length exceeds u32::MAX".to_string())
        })?;
        let header = DbRpcStreamFrameHeader {
            request_id,
            seq,
            flags: DBRPC_FRAME_ERROR,
            payload_len,
        };
        self.send_stream_frame(&header, bytes)
    }
}

/// Client-side cross-process DBRPC session bound to a `(cmd_ring, stream_ring)` SPSC pair.
#[derive(Debug)]
pub struct DbRpcClientSession {
    cmd_ring: Arc<SpscRing>,
    stream_ring: Arc<SpscRing>,
}

impl DbRpcClientSession {
    /// Send a DBRPC command request frame to the server over the bounded command [`SpscRing`].
    pub fn send_request(
        &self,
        header: &DbRpcHeader,
        payload: &[u8],
    ) -> Result<(), DbRpcEndpointError> {
        let total = DBRPC_HEADER_SIZE
            .checked_add(payload.len())
            .ok_or_else(|| {
                DbRpcEndpointError::Protocol("command frame total length overflow".to_string())
            })?;
        let cap = self.cmd_ring.payload_capacity();
        if total > cap {
            return Err(DbRpcEndpointError::Channel(ChannelError::PayloadTooLarge {
                len: total,
                capacity: cap,
            }));
        }
        let hdr_bytes = header.encode();
        self.cmd_ring.send_with(total, 0, |slot| {
            slot[..DBRPC_HEADER_SIZE].copy_from_slice(&hdr_bytes);
            if !payload.is_empty() {
                slot[DBRPC_HEADER_SIZE..].copy_from_slice(payload);
            }
        })?;
        Ok(())
    }

    /// Receive the next stream frame from the server within `timeout`, returning `Ok(None)` on
    /// timeout.
    pub fn recv_stream_frame(
        &self,
        timeout: Duration,
    ) -> Result<Option<(DbRpcStreamFrameHeader, Vec<u8>)>, DbRpcEndpointError> {
        let mut buf = vec![0u8; self.stream_ring.payload_capacity()];
        let Some(len) = self.stream_ring.recv_timeout(&mut buf, timeout)? else {
            return Ok(None);
        };
        if len < DBRPC_STREAM_FRAME_HEADER_SIZE {
            return Err(DbRpcEndpointError::Protocol(format!(
                "truncated stream frame: expected at least {} bytes, got {len}",
                DBRPC_STREAM_FRAME_HEADER_SIZE
            )));
        }
        let header = DbRpcStreamFrameHeader::decode(&buf[..DBRPC_STREAM_FRAME_HEADER_SIZE])?;
        let actual_payload = len - DBRPC_STREAM_FRAME_HEADER_SIZE;
        if header.payload_len as usize != actual_payload {
            return Err(DbRpcEndpointError::Protocol(format!(
                "stream frame payload_len ({}) disagrees with slot payload bytes ({actual_payload})",
                header.payload_len
            )));
        }
        let payload = buf[DBRPC_STREAM_FRAME_HEADER_SIZE..len].to_vec();
        Ok(Some((header, payload)))
    }
}

#[cfg(unix)]
mod unix_impl {
    use std::ffi::CString;
    use std::io::{ErrorKind, Read, Write};
    use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    use crate::broker_attach::{
        ACK_STATUS_OK, ACK_STATUS_REJECTED, AttachError, MAX_SECRET_BYTES, PeerAuthPolicy,
        RedactedSecret, SecurityCheckRole, authorize_peer_creds,
        check_parent_dir_security_with_policy, check_socket_security_with_policy, current_uid,
        query_peer_creds, read_exact_interruptible, validate_policy_non_empty,
    };
    use crate::buffer::{ChannelMode, RingLayout, SlotHeader};
    use crate::channel::{ChannelError, SpscRing};
    use crate::dbrpc::{DBRPC_HEADER_SIZE, DBRPC_STREAM_FRAME_HEADER_SIZE};
    use crate::shm::{ShmError, ShmRegion};

    use super::{
        DBRPC_ENDPOINT_MAGIC, DBRPC_ENDPOINT_VERSION, DbRpcClientSession, DbRpcEndpointClient,
        DbRpcEndpointConfig, DbRpcEndpointError, DbRpcEndpointServer, DbRpcServerSession,
    };

    const ACK_PAYLOAD_LEN: usize = 50;
    static SESSION_EPOCH: AtomicU64 = AtomicU64::new(1);

    fn map_attach_timeout(err: AttachError) -> DbRpcEndpointError {
        match err {
            AttachError::Timeout(_) => DbRpcEndpointError::Timeout,
            other => DbRpcEndpointError::Attach(other),
        }
    }

    fn verify_peer(stream: &UnixStream, policy: &PeerAuthPolicy) -> Result<(), AttachError> {
        let (peer_uid, peer_gid) = query_peer_creds(stream)?;
        authorize_peer_creds(peer_uid, peer_gid, current_uid(), policy)
    }

    fn send_ack_and_two_fds(
        stream: &UnixStream,
        fds: [RawFd; 2],
        cmd_layout: RingLayout,
        cmd_region_len: usize,
        stream_layout: RingLayout,
        stream_region_len: usize,
    ) -> Result<(), DbRpcEndpointError> {
        let mut payload = [0u8; ACK_PAYLOAD_LEN];
        payload[0] = ACK_STATUS_OK;
        payload[1] = 0;
        payload[2..10].copy_from_slice(&(cmd_layout.slot_size as u64).to_le_bytes());
        payload[10..18].copy_from_slice(&(cmd_layout.slots as u64).to_le_bytes());
        payload[18..26].copy_from_slice(&(cmd_region_len as u64).to_le_bytes());
        payload[26..34].copy_from_slice(&(stream_layout.slot_size as u64).to_le_bytes());
        payload[34..42].copy_from_slice(&(stream_layout.slots as u64).to_le_bytes());
        payload[42..50].copy_from_slice(&(stream_region_len as u64).to_le_bytes());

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
        let data_bytes = std::mem::size_of_val(&fds) as u32;
        // SAFETY: `CMSG_SPACE` evaluates aligned control buffer bytes needed for two `RawFd` values.
        let needed = unsafe { libc::CMSG_SPACE(data_bytes) } as usize;
        if needed > 128 {
            return Err(DbRpcEndpointError::Protocol(
                "SCM_RIGHTS control buffer too small".to_string(),
            ));
        }

        // SAFETY: Zeroed `msghdr` populated with stack-local `iov` and aligned `cmsg_space`.
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        // SAFETY: `cmsg_space.buf` is aligned to `cmsghdr` and holds `needed` bytes.
        msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() }.cast::<libc::c_void>();
        msg.msg_controllen = needed as _;

        // SAFETY: `msg` has valid `msg_control` capacity `needed`.
        let cmsg = unsafe { libc::CMSG_FIRSTHDR(&msg) };
        if cmsg.is_null() {
            return Err(DbRpcEndpointError::Protocol(
                "CMSG_FIRSTHDR returned null".to_string(),
            ));
        }
        // SAFETY: Populating `SCM_RIGHTS` header and copying two `RawFd` descriptors into `CMSG_DATA`.
        unsafe {
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(data_bytes) as _;
            std::ptr::copy_nonoverlapping(
                fds.as_ptr().cast::<u8>(),
                libc::CMSG_DATA(cmsg),
                data_bytes as usize,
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
                    return Err(DbRpcEndpointError::Timeout);
                }
                return Err(DbRpcEndpointError::Attach(AttachError::Io(err)));
            }
            break rc as usize;
        };
        if sent == 0 {
            return Err(DbRpcEndpointError::Protocol(
                "zero-byte sendmsg sending DBRPC session FDs".to_string(),
            ));
        }
        if sent < payload.len()
            && let Err(err) = (&*stream).write_all(&payload[sent..])
        {
            if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                return Err(DbRpcEndpointError::Timeout);
            }
            return Err(DbRpcEndpointError::Attach(AttachError::Io(err)));
        }
        Ok(())
    }

    pub(super) struct ReceivedRingsAck {
        pub(super) cmd_fd: OwnedFd,
        pub(super) stream_fd: OwnedFd,
        pub(super) cmd_layout: RingLayout,
        pub(super) cmd_region_len: usize,
        pub(super) stream_layout: RingLayout,
        pub(super) stream_region_len: usize,
    }

    pub(super) fn recv_ack_and_two_fds(
        stream: &UnixStream,
    ) -> Result<ReceivedRingsAck, DbRpcEndpointError> {
        let mut payload = [0u8; ACK_PAYLOAD_LEN];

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
            // SAFETY: Zeroed `msghdr` pointing to stack-local `iov` and aligned `cmsg_space`.
            let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
            msg.msg_iov = &mut iov;
            msg.msg_iovlen = 1;
            // SAFETY: `cmsg_space.buf` is aligned for `cmsghdr` and has length 128.
            msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() }.cast::<libc::c_void>();
            msg.msg_controllen = 128 as _;

            // SAFETY: Receiving DBRPC session ack and `SCM_RIGHTS` descriptors.
            let nread = unsafe { libc::recvmsg(stream.as_raw_fd(), &mut msg, recv_flags) };
            if nread < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == ErrorKind::Interrupted {
                    continue;
                }
                if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                    return Err(DbRpcEndpointError::Timeout);
                }
                return Err(DbRpcEndpointError::Attach(AttachError::Io(err)));
            }
            if nread == 0 {
                return Err(DbRpcEndpointError::Protocol(
                    "server closed UDS connection during DBRPC handshake".to_string(),
                ));
            }
            break (
                nread as usize,
                cmsg_space,
                msg.msg_flags,
                msg.msg_controllen,
            );
        };

        // Immediately wrap every received FD in `OwnedFd` with `FD_CLOEXEC` so any error path
        // drops and closes all received descriptors with zero leaks.
        let mut received_fds: Vec<OwnedFd> = Vec::new();
        // SAFETY: `cmsg_space.buf` holds the control bytes populated by `recvmsg`.
        let ctrl_base = unsafe { cmsg_space.buf.as_ptr() } as usize;
        #[allow(
            clippy::unnecessary_cast,
            reason = "libc::msghdr::msg_controllen is u32 on macOS and usize on Linux"
        )]
        // SAFETY: `cmsg_space.buf` is 128 bytes; clamp `msg_controllen` to buffer capacity.
        let ctrl_len = unsafe { (msg_controllen as usize).min(cmsg_space.buf.len()) };
        let ctrl_end = ctrl_base + ctrl_len;
        // SAFETY: `CMSG_LEN(0)` evaluates the aligned header size for zero data bytes.
        let hdr_data_offset = unsafe { libc::CMSG_LEN(0) } as usize;

        // SAFETY: Zeroed `msghdr` used strictly for `CMSG_FIRSTHDR`/`CMSG_NXTHDR` traversal.
        let mut probe_msg: libc::msghdr = unsafe { std::mem::zeroed() };
        // SAFETY: `cmsg_space.buf` is aligned for `cmsghdr` and bounded by `ctrl_len`.
        probe_msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() }.cast::<libc::c_void>();
        probe_msg.msg_controllen = ctrl_len as _;

        // SAFETY: Walking validated `cmsghdr` headers inside `cmsg_space.buf[..ctrl_len]`.
        let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(&probe_msg) };
        while !cmsg.is_null() {
            let cmsg_addr = cmsg as usize;
            if cmsg_addr < ctrl_base || cmsg_addr + std::mem::size_of::<libc::cmsghdr>() > ctrl_end
            {
                break;
            }
            // SAFETY: `cmsg` lies within `cmsg_space.buf[..ctrl_len]`.
            let hdr = unsafe { &*cmsg };
            let cmsg_len = hdr.cmsg_len as usize;
            if hdr.cmsg_level == libc::SOL_SOCKET
                && hdr.cmsg_type == libc::SCM_RIGHTS
                && cmsg_len >= hdr_data_offset
            {
                // SAFETY: `cmsg` has length at least `CMSG_LEN(0)`.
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
                        // SAFETY: `raw_fd` was installed in this process via `SCM_RIGHTS`.
                        unsafe {
                            let _ = libc::fcntl(raw_fd, libc::F_SETFD, libc::FD_CLOEXEC);
                            received_fds.push(OwnedFd::from_raw_fd(raw_fd));
                        }
                    }
                }
            }
            // SAFETY: Advancing within `probe_msg.msg_control[..ctrl_len]`.
            cmsg = unsafe { libc::CMSG_NXTHDR(&probe_msg, cmsg) };
        }

        if (msg_flags & libc::MSG_CTRUNC) != 0 {
            return Err(DbRpcEndpointError::Protocol(
                "SCM_RIGHTS control data truncated (MSG_CTRUNC)".to_string(),
            ));
        }
        if payload[0] != ACK_STATUS_OK {
            return Err(DbRpcEndpointError::Attach(AttachError::AuthFailed(
                "dbrpc endpoint authentication rejected",
            )));
        }
        if nread_usize < payload.len()
            && let Err(err) = (&*stream).read_exact(&mut payload[nread_usize..])
        {
            if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                return Err(DbRpcEndpointError::Timeout);
            }
            return Err(DbRpcEndpointError::Protocol(format!(
                "truncated DBRPC handshake ack frame: {err}"
            )));
        }
        if received_fds.len() != 2 {
            return Err(DbRpcEndpointError::Protocol(format!(
                "expected 2 SCM_RIGHTS ring FDs, got {}",
                received_fds.len()
            )));
        }

        let read_usize = |offset: usize| -> Result<usize, DbRpcEndpointError> {
            let v = crate::util::read_u64_le(&payload, offset).ok_or_else(|| {
                DbRpcEndpointError::Protocol("DBRPC ack payload truncated".to_string())
            })?;
            usize::try_from(v).map_err(|_| {
                DbRpcEndpointError::Protocol("DBRPC ack metadata overflows usize".to_string())
            })
        };
        let cmd_slot_size = read_usize(2)?;
        let cmd_slots = read_usize(10)?;
        let cmd_region_len = read_usize(18)?;
        let stream_slot_size = read_usize(26)?;
        let stream_slots = read_usize(34)?;
        let stream_region_len = read_usize(42)?;

        let min_cmd = core::mem::size_of::<SlotHeader>() + DBRPC_HEADER_SIZE;
        let min_stream = core::mem::size_of::<SlotHeader>() + DBRPC_STREAM_FRAME_HEADER_SIZE;
        let slot_align = core::mem::align_of::<SlotHeader>();
        if cmd_slots < 2
            || !cmd_slots.is_power_of_two()
            || cmd_slot_size < min_cmd
            || !cmd_slot_size.is_multiple_of(slot_align)
            || stream_slots < 2
            || !stream_slots.is_power_of_two()
            || stream_slot_size < min_stream
            || !stream_slot_size.is_multiple_of(slot_align)
        {
            return Err(DbRpcEndpointError::Channel(ChannelError::InvalidLayout));
        }

        let cmd_layout = RingLayout::try_new(cmd_slot_size, cmd_slots, ChannelMode::Spsc)
            .ok_or(DbRpcEndpointError::Channel(ChannelError::InvalidLayout))?;
        let stream_layout = RingLayout::try_new(stream_slot_size, stream_slots, ChannelMode::Spsc)
            .ok_or(DbRpcEndpointError::Channel(ChannelError::InvalidLayout))?;
        if cmd_region_len < cmd_layout.total_size || stream_region_len < stream_layout.total_size {
            return Err(DbRpcEndpointError::Protocol(
                "DBRPC ack region_len smaller than ring layout".to_string(),
            ));
        }

        let mut iter = received_fds.into_iter();
        let cmd_fd = iter.next().expect("checked len == 2");
        let stream_fd = iter.next().expect("checked len == 2");

        verify_fd_backing_size(cmd_fd.as_raw_fd(), cmd_region_len)?;
        verify_fd_backing_size(stream_fd.as_raw_fd(), stream_region_len)?;

        Ok(ReceivedRingsAck {
            cmd_fd,
            stream_fd,
            cmd_layout,
            cmd_region_len,
            stream_layout,
            stream_region_len,
        })
    }

    fn verify_fd_backing_size(fd: RawFd, expected_len: usize) -> Result<(), DbRpcEndpointError> {
        // SAFETY: Zeroed `libc::stat` is plain-old-data valid for `fstat` on open `fd`.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `fd` is an open descriptor owned by the caller.
        if unsafe { libc::fstat(fd, &mut st) } != 0 {
            return Err(DbRpcEndpointError::Shm(ShmError::Sys(
                std::io::Error::last_os_error(),
            )));
        }
        let Ok(actual) = usize::try_from(st.st_size) else {
            return Err(DbRpcEndpointError::Shm(ShmError::InvalidSize));
        };
        if actual < expected_len {
            return Err(DbRpcEndpointError::Protocol(format!(
                "received SCM_RIGHTS FD size ({actual}) smaller than announced region length ({expected_len})"
            )));
        }
        Ok(())
    }

    fn map_owned_fd(fd: OwnedFd, len: usize) -> Result<ShmRegion, ShmError> {
        let raw = fd.as_raw_fd();
        let region = ShmRegion::from_fd(raw, len)?;
        // Ownership of `raw` transferred into `region` on success; disarm `OwnedFd` drop.
        let _ = fd.into_raw_fd();
        Ok(region)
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

    impl DbRpcEndpointServer {
        /// Validate permissions according to `config.policy` and bind a Unix domain socket for
        /// cross-process DBRPC sessions.
        pub fn bind(
            socket_path: impl AsRef<Path>,
            secret: &[u8],
            config: DbRpcEndpointConfig,
        ) -> Result<Self, DbRpcEndpointError> {
            validate_policy_non_empty(&config.policy)?;
            let (cmd_layout, stream_layout) = config.validate_layouts()?;
            let redacted = RedactedSecret::new(secret.to_vec())?;
            let path = socket_path.as_ref().to_path_buf();
            check_parent_dir_security_with_policy(
                &path,
                &config.policy,
                SecurityCheckRole::ServerBind,
            )?;
            let allow_gid_cpath = if matches!(config.policy, PeerAuthPolicy::AllowGid(_)) {
                Some(CString::new(path.as_os_str().as_bytes()).map_err(|_| {
                    AttachError::InsecurePermissions(
                        "socket path contains interior NUL".to_string(),
                    )
                })?)
            } else {
                None
            };
            if let Ok(meta) = std::fs::symlink_metadata(&path) {
                if meta.file_type().is_socket() {
                    std::fs::remove_file(&path).map_err(AttachError::Io)?;
                } else {
                    return Err(DbRpcEndpointError::Attach(
                        AttachError::InsecurePermissions(format!(
                            "refusing to overwrite non-socket path {}",
                            path.display()
                        )),
                    ));
                }
            }
            let listener = UnixListener::bind(&path).map_err(AttachError::Io)?;
            let unlink_guard = SocketPathGuard::new(&path);
            match config.policy {
                PeerAuthPolicy::SameUid => {
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                        .map_err(AttachError::Io)?;
                }
                PeerAuthPolicy::AllowUids(_) => {
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666))
                        .map_err(AttachError::Io)?;
                }
                PeerAuthPolicy::AllowGid(gid) => {
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                        .map_err(AttachError::Io)?;
                    let meta = std::fs::symlink_metadata(&path).map_err(AttachError::Io)?;
                    if meta.gid() != gid {
                        let cpath = allow_gid_cpath.as_ref().expect("validated before bind");
                        // SAFETY: `cpath` is a valid NUL-terminated path `CString`; `uid_t::MAX` preserves UID.
                        if unsafe { libc::chown(cpath.as_ptr(), libc::uid_t::MAX, gid) } != 0 {
                            return Err(DbRpcEndpointError::Attach(AttachError::Io(
                                std::io::Error::last_os_error(),
                            )));
                        }
                    }
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o660))
                        .map_err(AttachError::Io)?;
                }
            }
            unlink_guard.disarm();
            Ok(Self {
                socket_path: path,
                listener,
                secret: redacted,
                config,
                cmd_layout,
                stream_layout,
            })
        }

        /// Accept one peer within `timeout`, authenticate credentials via [`PeerAuthPolicy`] and
        /// constant-time secret verification, allocate `(cmd_ring, stream_ring)` via
        /// [`ShmRegion::create_anonymous_or_spill`], and transfer both FDs via `SCM_RIGHTS`.
        pub fn accept_session(
            &self,
            timeout: Duration,
        ) -> Result<DbRpcServerSession, DbRpcEndpointError> {
            if timeout.is_zero() {
                return Err(DbRpcEndpointError::Timeout);
            }
            let deadline = Instant::now() + timeout;
            let mut stream = self.accept_with_deadline(deadline)?;

            if let Err(err) = verify_peer(&stream, &self.config.policy) {
                let _ = stream.set_write_timeout(Some(Duration::from_millis(10)));
                let _ = stream.write_all(&[ACK_STATUS_REJECTED]);
                return Err(DbRpcEndpointError::Attach(err));
            }
            stream.set_nonblocking(true).map_err(AttachError::Io)?;

            let mut header = [0u8; 8];
            read_exact_interruptible(
                &mut stream,
                &mut header,
                deadline,
                None,
                "timed out reading DBRPC handshake header",
                "truncated DBRPC handshake header",
            )
            .map_err(map_attach_timeout)?;
            if header[0..4] != DBRPC_ENDPOINT_MAGIC {
                return Err(DbRpcEndpointError::Protocol(
                    "invalid DBRPC endpoint handshake magic".to_string(),
                ));
            }
            let version = u16::from_le_bytes([header[4], header[5]]);
            if version != DBRPC_ENDPOINT_VERSION {
                return Err(DbRpcEndpointError::Protocol(format!(
                    "unsupported DBRPC endpoint handshake version {version}"
                )));
            }
            let secret_len = usize::from(u16::from_le_bytes([header[6], header[7]]));
            if secret_len == 0 || secret_len > MAX_SECRET_BYTES {
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_write_timeout(Some(Duration::from_millis(10)));
                let _ = stream.write_all(&[ACK_STATUS_REJECTED]);
                return Err(DbRpcEndpointError::Attach(AttachError::AuthFailed(
                    "invalid DBRPC attach secret length",
                )));
            }

            let mut candidate = vec![0u8; secret_len];
            read_exact_interruptible(
                &mut stream,
                &mut candidate,
                deadline,
                None,
                "timed out reading DBRPC attach secret",
                "truncated DBRPC attach secret",
            )
            .map_err(map_attach_timeout)?;

            stream.set_nonblocking(false).map_err(AttachError::Io)?;
            let write_rem = deadline.saturating_duration_since(Instant::now());
            if write_rem.is_zero() {
                return Err(DbRpcEndpointError::Timeout);
            }
            stream
                .set_write_timeout(Some(write_rem))
                .map_err(AttachError::Io)?;

            if !self.secret.matches_constant_time(&candidate) {
                let _ = stream.write_all(&[ACK_STATUS_REJECTED]);
                return Err(DbRpcEndpointError::Attach(AttachError::AuthFailed(
                    "dbrpc attach secret verification failed",
                )));
            }

            let (cmd_region, _) = ShmRegion::create_anonymous_or_spill(
                self.cmd_layout.total_size,
                self.config.headroom_margin,
            )?;
            let (stream_region, _) = ShmRegion::create_anonymous_or_spill(
                self.stream_layout.total_size,
                self.config.headroom_margin,
            )?;

            let cmd_fd = cmd_region.handle().ok_or_else(|| {
                DbRpcEndpointError::Protocol("command ShmRegion missing FD handle".to_string())
            })?;
            let stream_fd = stream_region.handle().ok_or_else(|| {
                DbRpcEndpointError::Protocol("stream ShmRegion missing FD handle".to_string())
            })?;
            let cmd_region_len = cmd_region.len();
            let stream_region_len = stream_region.len();

            let pid = std::process::id();
            let epoch = SESSION_EPOCH.fetch_add(2, Ordering::Relaxed);
            // SAFETY: Both regions were freshly created above with lengths >= `layout.total_size`
            // and are exclusively owned prior to `SpscRing::initialize`.
            let cmd_ring = Arc::new(unsafe {
                SpscRing::initialize(Arc::new(cmd_region), self.cmd_layout, pid, epoch)?
            });
            // SAFETY: `stream_region` is freshly created, page-aligned, and exclusively owned here.
            let stream_ring = Arc::new(unsafe {
                SpscRing::initialize(
                    Arc::new(stream_region),
                    self.stream_layout,
                    pid,
                    epoch.wrapping_add(1),
                )?
            });

            send_ack_and_two_fds(
                &stream,
                [cmd_fd, stream_fd],
                self.cmd_layout,
                cmd_region_len,
                self.stream_layout,
                stream_region_len,
            )?;

            Ok(DbRpcServerSession {
                cmd_ring,
                stream_ring,
            })
        }

        fn accept_with_deadline(
            &self,
            deadline: Instant,
        ) -> Result<UnixStream, DbRpcEndpointError> {
            self.listener
                .set_nonblocking(true)
                .map_err(AttachError::Io)?;
            loop {
                match self.listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        return Ok(stream);
                    }
                    Err(err) if err.kind() == ErrorKind::WouldBlock => {
                        let now = Instant::now();
                        if now >= deadline {
                            return Err(DbRpcEndpointError::Timeout);
                        }
                        let rem = deadline.saturating_duration_since(now);
                        let ms = rem.as_millis().clamp(1, i32::MAX as u128) as i32;
                        let mut pfd = libc::pollfd {
                            fd: self.listener.as_raw_fd(),
                            events: libc::POLLIN,
                            revents: 0,
                        };
                        // SAFETY: `pfd` covers the open listener descriptor for a bounded poll slice.
                        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
                        if rc < 0 {
                            let io_err = std::io::Error::last_os_error();
                            if io_err.kind() == ErrorKind::Interrupted {
                                continue;
                            }
                            return Err(DbRpcEndpointError::Attach(AttachError::Io(io_err)));
                        }
                    }
                    Err(err) => return Err(DbRpcEndpointError::Attach(AttachError::Io(err))),
                }
            }
        }
    }

    impl DbRpcEndpointClient {
        /// Connect to a [`DbRpcEndpointServer`], validate socket security and server credentials
        /// via `policy`, authenticate with `secret`, receive `[cmd_fd, stream_fd]` over
        /// `SCM_RIGHTS`, and attach both [`SpscRing`] channels.
        pub fn connect(
            socket_path: impl AsRef<Path>,
            secret: &[u8],
            policy: PeerAuthPolicy,
            timeout: Duration,
        ) -> Result<DbRpcClientSession, DbRpcEndpointError> {
            if timeout.is_zero() {
                return Err(DbRpcEndpointError::Timeout);
            }
            validate_policy_non_empty(&policy)?;
            let redacted = RedactedSecret::new(secret.to_vec())?;
            let path = socket_path.as_ref();
            check_socket_security_with_policy(path, &policy, SecurityCheckRole::ClientAttach)?;

            let mut stream = UnixStream::connect(path).map_err(AttachError::Io)?;
            stream
                .set_read_timeout(Some(timeout))
                .map_err(AttachError::Io)?;
            stream
                .set_write_timeout(Some(timeout))
                .map_err(AttachError::Io)?;
            verify_peer(&stream, &policy)?;

            let mut frame = Vec::with_capacity(8 + redacted.bytes.len());
            frame.extend_from_slice(&DBRPC_ENDPOINT_MAGIC);
            frame.extend_from_slice(&DBRPC_ENDPOINT_VERSION.to_le_bytes());
            frame.extend_from_slice(&(redacted.bytes.len() as u16).to_le_bytes());
            frame.extend_from_slice(&redacted.bytes);
            if let Err(err) = stream.write_all(&frame) {
                if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                    return Err(DbRpcEndpointError::Timeout);
                }
                if matches!(
                    err.kind(),
                    ErrorKind::BrokenPipe | ErrorKind::ConnectionReset
                ) && let Err(ack_err @ DbRpcEndpointError::Attach(AttachError::AuthFailed(_))) =
                    recv_ack_and_two_fds(&stream)
                {
                    return Err(ack_err);
                }
                return Err(DbRpcEndpointError::Attach(AttachError::Io(err)));
            }

            let ack = recv_ack_and_two_fds(&stream)?;
            let cmd_region = Arc::new(map_owned_fd(ack.cmd_fd, ack.cmd_region_len)?);
            let stream_region = Arc::new(map_owned_fd(ack.stream_fd, ack.stream_region_len)?);

            // SAFETY: Both regions are mapped with validated backing sizes >= `layout.total_size`
            // and remain owned by `Arc<ShmRegion>` for the full lifetime of each `SpscRing`.
            let cmd_ring = Arc::new(unsafe { SpscRing::attach(cmd_region, ack.cmd_layout)? });
            // SAFETY: `stream_region` is mapped, aligned, and validated above.
            let stream_ring =
                Arc::new(unsafe { SpscRing::attach(stream_region, ack.stream_layout)? });

            Ok(DbRpcClientSession {
                cmd_ring,
                stream_ring,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_frame_header_roundtrip_and_truncation() {
        let hdr = DbRpcStreamFrameHeader {
            request_id: 0x0123_4567_89AB_CDEF,
            seq: 42,
            flags: DBRPC_FRAME_ARROW_BATCH | DBRPC_FRAME_INLINE,
            payload_len: 16_384,
        };
        let encoded = hdr.encode();
        assert_eq!(encoded.len(), DBRPC_STREAM_FRAME_HEADER_SIZE);
        let decoded = DbRpcStreamFrameHeader::decode(&encoded).expect("decode valid header");
        assert_eq!(decoded, hdr);

        let err = DbRpcStreamFrameHeader::decode(&encoded[..23]).unwrap_err();
        assert!(matches!(err, DbRpcEndpointError::Protocol(_)));
    }

    #[test]
    fn config_rejects_non_power_of_two_and_undersized_slots() {
        let bad_slots = DbRpcEndpointConfig {
            cmd_slots: 3,
            ..Default::default()
        };
        assert!(matches!(
            bad_slots.validate_layouts(),
            Err(DbRpcEndpointError::Channel(ChannelError::InvalidLayout))
        ));

        let bad_size = DbRpcEndpointConfig {
            stream_slot_size: 16,
            ..Default::default()
        };
        assert!(matches!(
            bad_size.validate_layouts(),
            Err(DbRpcEndpointError::Channel(ChannelError::InvalidLayout))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn recv_ack_and_two_fds_rejects_wrong_fd_counts_without_leaks_and_sets_cloexec() {
        use std::io::Read;
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
        use std::os::unix::net::UnixStream;

        let cfg = DbRpcEndpointConfig::default();
        let (cmd_layout, stream_layout) = cfg.validate_layouts().expect("valid default layouts");

        let make_ack_payload = |cmd_len: usize, stream_len: usize| -> [u8; 50] {
            let mut payload = [0u8; 50];
            payload[0] = crate::broker_attach::ACK_STATUS_OK;
            payload[2..10].copy_from_slice(&(cmd_layout.slot_size as u64).to_le_bytes());
            payload[10..18].copy_from_slice(&(cmd_layout.slots as u64).to_le_bytes());
            payload[18..26].copy_from_slice(&(cmd_len as u64).to_le_bytes());
            payload[26..34].copy_from_slice(&(stream_layout.slot_size as u64).to_le_bytes());
            payload[34..42].copy_from_slice(&(stream_layout.slots as u64).to_le_bytes());
            payload[42..50].copy_from_slice(&(stream_len as u64).to_le_bytes());
            payload
        };

        let send_raw = |stream: &UnixStream, payload: &mut [u8; 50], fds: &[RawFd]| {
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
            // SAFETY: Zeroed `msghdr` populated with valid `iov` and optional `cmsg_space`.
            let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
            msg.msg_iov = &mut iov;
            msg.msg_iovlen = 1;
            if !fds.is_empty() {
                let data_bytes = std::mem::size_of_val(fds) as u32;
                // SAFETY: `CMSG_SPACE` computes aligned buffer bytes for `fds`.
                let needed = unsafe { libc::CMSG_SPACE(data_bytes) } as usize;
                // SAFETY: `cmsg_space.buf` is aligned to `cmsghdr` and holds `needed` bytes.
                msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() }.cast::<libc::c_void>();
                msg.msg_controllen = needed as _;
                // SAFETY: Populating `SCM_RIGHTS` header with `fds`.
                unsafe {
                    let cmsg = libc::CMSG_FIRSTHDR(&msg);
                    assert!(!cmsg.is_null());
                    (*cmsg).cmsg_level = libc::SOL_SOCKET;
                    (*cmsg).cmsg_type = libc::SCM_RIGHTS;
                    (*cmsg).cmsg_len = libc::CMSG_LEN(data_bytes) as _;
                    std::ptr::copy_nonoverlapping(
                        fds.as_ptr().cast::<u8>(),
                        libc::CMSG_DATA(cmsg),
                        data_bytes as usize,
                    );
                }
            }
            // SAFETY: `stream` and `msg` are valid for `sendmsg`.
            assert_eq!(unsafe { libc::sendmsg(stream.as_raw_fd(), &msg, 0) }, 50);
        };

        // 1. 0 FDs rejected.
        {
            let (server, client) = UnixStream::pair().expect("pair");
            let mut payload = make_ack_payload(cmd_layout.total_size, stream_layout.total_size);
            send_raw(&server, &mut payload, &[]);
            let err = unix_impl::recv_ack_and_two_fds(&client)
                .err()
                .expect("0 FDs must fail");
            assert!(matches!(err, DbRpcEndpointError::Protocol(_)));
        }

        // 2. 1 FD and 3 FDs rejected with zero FD leaks (verified via pipe EOF).
        for count in [1usize, 3usize] {
            let (server, client) = UnixStream::pair().expect("pair");
            let mut pipe_fds: [RawFd; 2] = [-1; 2];
            // SAFETY: `pipe_fds` points to 2 writable `RawFd` slots.
            assert_eq!(unsafe { libc::pipe(pipe_fds.as_mut_ptr()) }, 0);
            // SAFETY: Both descriptors were opened cleanly by `libc::pipe`.
            let (read_fd, write_fd) = unsafe {
                (
                    OwnedFd::from_raw_fd(pipe_fds[0]),
                    OwnedFd::from_raw_fd(pipe_fds[1]),
                )
            };
            let mut payload = make_ack_payload(cmd_layout.total_size, stream_layout.total_size);
            let fds = vec![write_fd.as_raw_fd(); count];
            send_raw(&server, &mut payload, &fds);
            drop(write_fd);

            let err = unix_impl::recv_ack_and_two_fds(&client)
                .err()
                .expect("wrong FD count must fail");
            assert!(matches!(err, DbRpcEndpointError::Protocol(_)));

            let mut reader = std::fs::File::from(read_fd);
            let mut probe = [0u8; 1];
            let n = reader.read(&mut probe).expect("pipe EOF check");
            assert_eq!(
                n, 0,
                "all {count} received FDs must be closed on rejection without leaking"
            );
        }

        // 3. Valid 2-FD receipt sets FD_CLOEXEC on both descriptors.
        {
            let (server, client) = UnixStream::pair().expect("pair");
            let (cmd_shm, _) =
                crate::shm::ShmRegion::create_anonymous_or_spill(cmd_layout.total_size, 0)
                    .expect("cmd shm");
            let (stream_shm, _) =
                crate::shm::ShmRegion::create_anonymous_or_spill(stream_layout.total_size, 0)
                    .expect("stream shm");
            let mut payload = make_ack_payload(cmd_shm.len(), stream_shm.len());
            send_raw(
                &server,
                &mut payload,
                &[
                    cmd_shm.handle().expect("cmd fd"),
                    stream_shm.handle().expect("stream fd"),
                ],
            );

            let ack = unix_impl::recv_ack_and_two_fds(&client).expect("valid 2-FD receipt");
            for fd in [ack.cmd_fd.as_raw_fd(), ack.stream_fd.as_raw_fd()] {
                // SAFETY: `fd` is an open descriptor owned by `ack`.
                let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
                assert!(flags >= 0, "F_GETFD failed on received fd");
                assert_ne!(
                    flags & libc::FD_CLOEXEC,
                    0,
                    "received SCM_RIGHTS fd must have FD_CLOEXEC set"
                );
            }
            assert_eq!(ack.cmd_layout.slot_size, cmd_layout.slot_size);
            assert_eq!(ack.cmd_layout.slots, cmd_layout.slots);
            assert_eq!(ack.stream_layout.slot_size, stream_layout.slot_size);
            assert_eq!(ack.stream_layout.slots, stream_layout.slots);
            assert_eq!(ack.cmd_region_len, cmd_shm.len());
            assert_eq!(ack.stream_region_len, stream_shm.len());
        }
    }
}
