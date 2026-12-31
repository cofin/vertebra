#[cfg(unix)]
mod unix_tests {
    use super::super::unix::recv_ack_and_fd;
    use super::super::*;
    use std::io::{Read, Write};
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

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

#[cfg(windows)]
mod windows_tests {
    use super::super::windows::derive_pipe_name;
    use super::super::*;
    use std::os::windows::io::{FromRawHandle, OwnedHandle};
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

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
