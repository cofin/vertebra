#[cfg(unix)]
mod unix_tests {
    use super::super::unix::{
        SecurityCheckRole, authorize_peer_creds, recv_ack_and_fd, validate_parent_dir_meta,
        validate_socket_meta,
    };
    use super::super::*;
    use std::io::{Read, Write};
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    fn test_uid_gid() -> (u32, u32) {
        // SAFETY: `geteuid` and `getegid` have no preconditions and always succeed on Unix.
        unsafe { (libc::geteuid(), libc::getegid()) }
    }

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
        let (shm, _) =
            crate::shm::ShmRegion::create_anonymous_or_spill(4096, 0).expect("anon/spill shm");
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
        let (shm, _) =
            crate::shm::ShmRegion::create_anonymous_or_spill(4096, 0).expect("anon/spill shm");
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

    #[test]
    fn peer_auth_policy_predicate_and_credential_matrix() {
        let dir = Path::new("/tmp/vtb-synthetic-dir");
        let sock = Path::new("/tmp/vtb-synthetic-dir/broker.sock");

        // authorize_peer_creds: SameUid, AllowGid (primary effective GID), AllowUids.
        assert!(authorize_peer_creds(1000, 2000, 1000, &PeerAuthPolicy::SameUid).is_ok());
        assert!(matches!(
            authorize_peer_creds(1001, 2000, 1000, &PeerAuthPolicy::SameUid),
            Err(AttachError::AuthFailed(_))
        ));

        assert!(authorize_peer_creds(1001, 2000, 1000, &PeerAuthPolicy::AllowGid(2000)).is_ok());
        assert!(matches!(
            authorize_peer_creds(1000, 2001, 1000, &PeerAuthPolicy::AllowGid(2000)),
            Err(AttachError::AuthFailed(_))
        ));

        assert!(
            authorize_peer_creds(1001, 2000, 1000, &PeerAuthPolicy::AllowUids(vec![1001])).is_ok()
        );
        assert!(matches!(
            authorize_peer_creds(1002, 2000, 1000, &PeerAuthPolicy::AllowUids(vec![1001])),
            Err(AttachError::AuthFailed(_))
        ));
        assert!(matches!(
            authorize_peer_creds(1000, 2000, 1000, &PeerAuthPolicy::AllowUids(vec![])),
            Err(AttachError::AuthFailed(_))
        ));

        // ServerBind vs ClientAttach parent-directory and socket predicates.
        let gid_pol = PeerAuthPolicy::AllowGid(500);
        // ServerBind requires owner == local_uid and gid == 500 and mode == 0o750.
        assert!(
            validate_parent_dir_meta(
                dir,
                1000,
                500,
                0o750,
                1000,
                &gid_pol,
                SecurityCheckRole::ServerBind
            )
            .is_ok()
        );
        assert!(matches!(
            validate_parent_dir_meta(
                dir,
                1001,
                500,
                0o750,
                1000,
                &gid_pol,
                SecurityCheckRole::ServerBind
            ),
            Err(AttachError::InsecurePermissions(_))
        ));
        // ClientAttach allows cross-UID owner if gid matches 500 and mode is 0o750.
        assert!(
            validate_parent_dir_meta(
                dir,
                1001,
                500,
                0o750,
                1000,
                &gid_pol,
                SecurityCheckRole::ClientAttach
            )
            .is_ok()
        );
        // World-readable or group-writable directory rejected under AllowGid.
        for bad_mode in [0o755, 0o770, 0o754] {
            assert!(matches!(
                validate_parent_dir_meta(
                    dir,
                    1001,
                    500,
                    bad_mode,
                    1000,
                    &gid_pol,
                    SecurityCheckRole::ClientAttach
                ),
                Err(AttachError::InsecurePermissions(_))
            ));
        }
        // Socket world bits rejected under AllowGid; 0o660 accepted for matching GID.
        assert!(
            validate_socket_meta(
                sock,
                1001,
                500,
                0o660,
                1000,
                &gid_pol,
                SecurityCheckRole::ClientAttach
            )
            .is_ok()
        );
        assert!(matches!(
            validate_socket_meta(
                sock,
                1001,
                500,
                0o664,
                1000,
                &gid_pol,
                SecurityCheckRole::ClientAttach
            ),
            Err(AttachError::InsecurePermissions(_))
        ));

        let uid_pol = PeerAuthPolicy::AllowUids(vec![1001]);
        // ServerBind rejects non-euid parent dir; ClientAttach accepts allowlisted server UID.
        assert!(matches!(
            validate_parent_dir_meta(
                dir,
                1001,
                500,
                0o711,
                1000,
                &uid_pol,
                SecurityCheckRole::ServerBind
            ),
            Err(AttachError::InsecurePermissions(_))
        ));
        assert!(
            validate_parent_dir_meta(
                dir,
                1001,
                500,
                0o711,
                1000,
                &uid_pol,
                SecurityCheckRole::ClientAttach
            )
            .is_ok()
        );
        // Group-writable or world-writable parent dir rejected under AllowUids.
        for bad_mode in [0o775, 0o777, 0o720, 0o702] {
            assert!(matches!(
                validate_parent_dir_meta(
                    dir,
                    1000,
                    500,
                    bad_mode,
                    1000,
                    &uid_pol,
                    SecurityCheckRole::ServerBind
                ),
                Err(AttachError::InsecurePermissions(_))
            ));
        }
        // ClientAttach allows 0o666 socket owned by allowlisted UID, rejects un-allowlisted UID.
        assert!(
            validate_socket_meta(
                sock,
                1001,
                500,
                0o666,
                1000,
                &uid_pol,
                SecurityCheckRole::ClientAttach
            )
            .is_ok()
        );
        assert!(matches!(
            validate_socket_meta(
                sock,
                1002,
                500,
                0o666,
                1000,
                &uid_pol,
                SecurityCheckRole::ClientAttach
            ),
            Err(AttachError::InsecurePermissions(_))
        ));
    }

    #[test]
    fn uds_peer_auth_policies_live_roundtrip_and_negative_rejections() {
        let (uid, gid) = test_uid_gid();
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shm, _) =
            crate::shm::ShmRegion::create_anonymous_or_spill(4096, 0).expect("anon/spill shm");
        let shm_fd = shm.handle().expect("shm handle");

        // 1. SameUid rejects 0o750 parent dir, succeeds on 0o700, rejects wrong secret.
        let same_dir = tmp.path().join("same");
        std::fs::create_dir(&same_dir).expect("mkdir same");
        std::fs::set_permissions(&same_dir, std::fs::Permissions::from_mode(0o750))
            .expect("chmod 0750");
        let same_sock = same_dir.join("broker.sock");
        assert!(matches!(
            BrokerAttachServer::bind(&same_sock, b"sec-same", shm_fd, 4096),
            Err(AttachError::InsecurePermissions(_))
        ));
        std::fs::set_permissions(&same_dir, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");
        let same_srv =
            BrokerAttachServer::bind(&same_sock, b"sec-same", shm_fd, 4096).expect("bind SameUid");
        let same_handle = same_srv.start_background().expect("start SameUid");
        assert!(matches!(
            BrokerAttachClient::attach(&same_sock, b"wrong", Duration::from_secs(2)),
            Err(AttachError::AuthFailed(_))
        ));
        let (_fd, sz) = BrokerAttachClient::attach(&same_sock, b"sec-same", Duration::from_secs(2))
            .expect("attach SameUid");
        assert_eq!(sz, 4096);
        same_handle.stop();

        // 2. AllowGid(current_gid): rejects 0o755, succeeds on 0o750/0o660, rejects wrong secret.
        let gid_dir = tmp.path().join("gid");
        std::fs::create_dir(&gid_dir).expect("mkdir gid");
        // Ensure parent dir group matches current effective gid (macOS /var/folders may inherit staff/wheel).
        let gid_cpath = std::ffi::CString::new(gid_dir.to_string_lossy().as_bytes()).unwrap();
        // SAFETY: `gid_cpath` is a valid NUL-terminated path `CString`.
        let _ = unsafe { libc::chown(gid_cpath.as_ptr(), libc::uid_t::MAX, gid) };
        std::fs::set_permissions(&gid_dir, std::fs::Permissions::from_mode(0o755))
            .expect("chmod 0755");
        let gid_sock = gid_dir.join("broker.sock");
        assert!(matches!(
            BrokerAttachServer::bind_with_policy(
                &gid_sock,
                b"sec-gid",
                shm_fd,
                4096,
                PeerAuthPolicy::AllowGid(gid),
            ),
            Err(AttachError::InsecurePermissions(_))
        ));
        std::fs::set_permissions(&gid_dir, std::fs::Permissions::from_mode(0o750))
            .expect("chmod 0750");
        let gid_srv = BrokerAttachServer::bind_with_policy(
            &gid_sock,
            b"sec-gid",
            shm_fd,
            4096,
            PeerAuthPolicy::AllowGid(gid),
        )
        .expect("bind AllowGid");
        let sock_mode = std::fs::symlink_metadata(&gid_sock)
            .expect("stat gid sock")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(sock_mode, 0o660);
        let gid_handle = gid_srv.start_background().expect("start AllowGid");
        assert!(matches!(
            BrokerAttachClient::attach_with_policy(
                &gid_sock,
                b"wrong",
                PeerAuthPolicy::AllowGid(gid),
                Duration::from_secs(2),
            ),
            Err(AttachError::AuthFailed(_))
        ));
        let (_fd, sz) = BrokerAttachClient::attach_with_policy(
            &gid_sock,
            b"sec-gid",
            PeerAuthPolicy::AllowGid(gid),
            Duration::from_secs(2),
        )
        .expect("attach AllowGid");
        assert_eq!(sz, 4096);
        gid_handle.stop();

        // 3. AllowUids: empty fails closed, 0o777 fails, allowlisted UID succeeds, disallowed UID rejected.
        let uid_dir = tmp.path().join("uids");
        std::fs::create_dir(&uid_dir).expect("mkdir uids");
        let uid_sock = uid_dir.join("broker.sock");
        assert!(matches!(
            BrokerAttachServer::bind_with_policy(
                &uid_sock,
                b"sec-uid",
                shm_fd,
                4096,
                PeerAuthPolicy::AllowUids(vec![]),
            ),
            Err(AttachError::AuthFailed(_))
        ));
        std::fs::set_permissions(&uid_dir, std::fs::Permissions::from_mode(0o777))
            .expect("chmod 0777");
        assert!(matches!(
            BrokerAttachServer::bind_with_policy(
                &uid_sock,
                b"sec-uid",
                shm_fd,
                4096,
                PeerAuthPolicy::AllowUids(vec![uid]),
            ),
            Err(AttachError::InsecurePermissions(_))
        ));
        std::fs::set_permissions(&uid_dir, std::fs::Permissions::from_mode(0o711))
            .expect("chmod 0711");
        let ok_srv = BrokerAttachServer::bind_with_policy(
            &uid_sock,
            b"sec-uid",
            shm_fd,
            4096,
            PeerAuthPolicy::AllowUids(vec![uid]),
        )
        .expect("bind AllowUids ok");
        let ok_handle = ok_srv.start_background().expect("start AllowUids ok");
        assert!(matches!(
            BrokerAttachClient::attach_with_policy(
                &uid_sock,
                b"wrong-uid-secret",
                PeerAuthPolicy::AllowUids(vec![uid]),
                Duration::from_secs(2),
            ),
            Err(AttachError::AuthFailed(_))
        ));
        let (_fd, sz) = BrokerAttachClient::attach_with_policy(
            &uid_sock,
            b"sec-uid",
            PeerAuthPolicy::AllowUids(vec![uid]),
            Duration::from_secs(2),
        )
        .expect("attach AllowUids ok");
        assert_eq!(sz, 4096);
        ok_handle.stop();

        // Server rejects local client when local UID is excluded from AllowUids.
        let deny_srv = BrokerAttachServer::bind_with_policy(
            &uid_sock,
            b"sec-uid",
            shm_fd,
            4096,
            PeerAuthPolicy::AllowUids(vec![uid.wrapping_add(1)]),
        )
        .expect("bind AllowUids deny");
        let deny_thread = std::thread::spawn(move || deny_srv.serve_one(Duration::from_secs(2)));
        let client_res = BrokerAttachClient::attach_with_policy(
            &uid_sock,
            b"sec-uid",
            PeerAuthPolicy::AllowUids(vec![uid]),
            Duration::from_secs(2),
        );
        assert!(
            matches!(client_res, Err(AttachError::AuthFailed(_))),
            "expected client AuthFailed on server UID rejection, got {client_res:?}"
        );
        let server_res = deny_thread.join().expect("join deny server");
        assert!(
            matches!(server_res, Err(AttachError::AuthFailed(_))),
            "expected server AuthFailed on UID mismatch, got {server_res:?}"
        );
    }

    #[test]
    fn symlink_parent_dir_and_socket_paths_are_rejected() {
        let (uid, _) = test_uid_gid();
        let tmp = tempfile::tempdir().expect("tempdir");
        let real_dir = tmp.path().join("real");
        std::fs::create_dir(&real_dir).expect("mkdir real");
        std::fs::set_permissions(&real_dir, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");

        let link_dir = tmp.path().join("link_dir");
        std::os::unix::fs::symlink(&real_dir, &link_dir).expect("symlink parent dir");

        let (shm, _) =
            crate::shm::ShmRegion::create_anonymous_or_spill(4096, 0).expect("anon/spill shm");
        let shm_fd = shm.handle().expect("shm handle");
        let via_link_dir = link_dir.join("broker.sock");

        assert!(matches!(
            BrokerAttachServer::bind(&via_link_dir, b"sec-sym", shm_fd, 4096),
            Err(AttachError::InsecurePermissions(_))
        ));
        assert!(matches!(
            BrokerAttachClient::attach(&via_link_dir, b"sec-sym", Duration::from_secs(1)),
            Err(AttachError::InsecurePermissions(_))
        ));

        let real_sock = real_dir.join("real.sock");
        let srv =
            BrokerAttachServer::bind(&real_sock, b"sec-sym", shm_fd, 4096).expect("bind real");
        let link_sock = real_dir.join("link.sock");
        std::os::unix::fs::symlink(&real_sock, &link_sock).expect("symlink socket");

        assert!(matches!(
            BrokerAttachServer::bind(&link_sock, b"sec-sym", shm_fd, 4096),
            Err(AttachError::InsecurePermissions(_))
        ));
        assert!(matches!(
            BrokerAttachClient::attach(&link_sock, b"sec-sym", Duration::from_secs(1)),
            Err(AttachError::InsecurePermissions(_))
        ));
        assert!(matches!(
            BrokerAttachClient::attach_with_policy(
                &link_sock,
                b"sec-sym",
                PeerAuthPolicy::AllowUids(vec![uid]),
                Duration::from_secs(1),
            ),
            Err(AttachError::InsecurePermissions(_))
        ));
        drop(srv);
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

    #[test]
    fn windows_policy_rejects_unix_only_allow_gid_and_allow_uids() {
        let pid = std::process::id();
        let pipe_path = PathBuf::from(format!(r"\\.\pipe\vtb-attach-unit-pol-{pid}"));
        let shm = crate::shm::ShmRegion::create(4096).expect("create windows shm");
        let handle = shm.handle().expect("windows shm handle");

        assert!(matches!(
            BrokerAttachServer::bind_with_policy(
                &pipe_path,
                b"sec-win",
                handle,
                4096,
                PeerAuthPolicy::AllowGid(100),
            ),
            Err(AttachError::UnsupportedPlatform)
        ));
        assert!(matches!(
            BrokerAttachServer::bind_with_policy(
                &pipe_path,
                b"sec-win",
                handle,
                4096,
                PeerAuthPolicy::AllowUids(vec![100]),
            ),
            Err(AttachError::UnsupportedPlatform)
        ));
        assert!(matches!(
            BrokerAttachClient::attach_with_policy(
                &pipe_path,
                b"sec-win",
                PeerAuthPolicy::AllowGid(100),
                Duration::from_secs(1),
            ),
            Err(AttachError::UnsupportedPlatform)
        ));
        assert!(matches!(
            BrokerAttachClient::attach_with_policy(
                &pipe_path,
                b"sec-win",
                PeerAuthPolicy::AllowUids(vec![100]),
                Duration::from_secs(1),
            ),
            Err(AttachError::UnsupportedPlatform)
        ));
    }
}
