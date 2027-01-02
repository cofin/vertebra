//! Cross-process integration tests for `vertebra_core::dbrpc::endpoint`.

#[cfg(unix)]
mod unix_tests {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixStream;
    use std::path::PathBuf;
    use std::process::Command;
    use std::time::Duration;

    use vertebra_core::broker_attach::{AttachError, PeerAuthPolicy};
    use vertebra_core::dbrpc::{
        DBRPC_ENDPOINT_MAGIC, DBRPC_FRAME_ARROW_BATCH, DBRPC_FRAME_EOS, DBRPC_FRAME_ERROR,
        DBRPC_FRAME_SCHEMA, DbRpcEndpointClient, DbRpcEndpointConfig, DbRpcEndpointError,
        DbRpcEndpointServer, DbRpcHeader, DbRpcOp, DbRpcStreamFrameHeader,
    };

    const CHILD_MODE_ENV: &str = "VTB_DBRPC_EP_CHILD_MODE";
    const CHILD_SOCK_ENV: &str = "VTB_DBRPC_EP_SOCK";
    const CHILD_SECRET_ENV: &str = "VTB_DBRPC_EP_SECRET";
    const CHILD_POLICY_ENV: &str = "VTB_DBRPC_EP_POLICY";

    fn current_uid() -> u32 {
        // SAFETY: `geteuid` has no preconditions and always succeeds on Unix.
        unsafe { libc::geteuid() }
    }

    fn run_child_if_requested() -> bool {
        let Ok(mode) = std::env::var(CHILD_MODE_ENV) else {
            return false;
        };
        let sock = PathBuf::from(std::env::var(CHILD_SOCK_ENV).expect("child sock path"));
        let secret = std::env::var(CHILD_SECRET_ENV)
            .expect("child secret")
            .into_bytes();
        let policy = match std::env::var(CHILD_POLICY_ENV).as_deref() {
            Ok("allow_self_uid") => PeerAuthPolicy::AllowUids(vec![current_uid()]),
            _ => PeerAuthPolicy::SameUid,
        };

        match mode.as_str() {
            "stream_batches" => {
                let session =
                    DbRpcEndpointClient::connect(&sock, &secret, policy, Duration::from_secs(5))
                        .expect("child connect");
                let req_hdr = DbRpcHeader::new(DbRpcOp::Execute, 777, 3, 9);
                session
                    .send_request(&req_hdr, b"SELECT id, payload FROM stream_test")
                    .expect("child send_request");

                let (schema_hdr, schema_payload) = session
                    .recv_stream_frame(Duration::from_secs(5))
                    .expect("child recv schema")
                    .expect("schema frame present");
                assert_eq!(schema_hdr.request_id, 777);
                assert_eq!(schema_hdr.seq, 0);
                assert_eq!(schema_hdr.flags, DBRPC_FRAME_SCHEMA);
                assert_eq!(schema_payload, b"ARROW_SCHEMA_IPC_FRAME_V1");

                for batch_idx in 0u64..32 {
                    let (hdr, payload) = session
                        .recv_stream_frame(Duration::from_secs(5))
                        .expect("child recv batch")
                        .expect("batch frame present");
                    assert_eq!(hdr.request_id, 777);
                    assert_eq!(hdr.seq, batch_idx + 1);
                    assert_eq!(hdr.flags, DBRPC_FRAME_ARROW_BATCH);
                    let expected_len = 2048 + (batch_idx as usize) * 37;
                    assert_eq!(payload.len(), expected_len);
                    assert!(
                        payload
                            .iter()
                            .all(|&b| b == (batch_idx as u8).wrapping_mul(7).wrapping_add(3)),
                        "batch {batch_idx} payload mismatch"
                    );
                }

                let (eos_hdr, eos_payload) = session
                    .recv_stream_frame(Duration::from_secs(5))
                    .expect("child recv eos")
                    .expect("eos frame present");
                assert_eq!(eos_hdr.request_id, 777);
                assert_eq!(eos_hdr.seq, 33);
                assert_eq!(eos_hdr.flags, DBRPC_FRAME_EOS);
                assert!(eos_payload.is_empty());
            }
            "expect_auth_failed" => {
                let err =
                    DbRpcEndpointClient::connect(&sock, &secret, policy, Duration::from_secs(5))
                        .expect_err("child auth must fail");
                assert!(
                    matches!(err, DbRpcEndpointError::Attach(AttachError::AuthFailed(_))),
                    "expected AuthFailed in child, got {err:?}"
                );
            }
            other => panic!("unknown child mode {other}"),
        }
        true
    }

    #[test]
    fn cross_process_arrow_ipc_stream_with_wrap_around_backpressure() {
        if run_child_if_requested() {
            return;
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let sock_dir = dir.path().join("ep");
        std::fs::create_dir(&sock_dir).expect("mkdir");
        std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");
        let sock_path = sock_dir.join("dbrpc.sock");

        // Small stream_slots (4) forces multi-process wrap-around and futex/ulock backpressure
        // while streaming 32 batches + schema + EOS.
        let config = DbRpcEndpointConfig {
            cmd_slot_size: 4096,
            cmd_slots: 4,
            stream_slot_size: 8192,
            stream_slots: 4,
            policy: PeerAuthPolicy::SameUid,
            headroom_margin: 8 * 1024 * 1024,
        };
        let secret = b"cross-proc-dbrpc-secret-32-bytes";
        let server = DbRpcEndpointServer::bind(&sock_path, secret, config).expect("bind server");

        let exe = std::env::current_exe().expect("current_exe");
        let mut child = Command::new(&exe)
            .env(CHILD_MODE_ENV, "stream_batches")
            .env(CHILD_SOCK_ENV, &sock_path)
            .env(CHILD_SECRET_ENV, std::str::from_utf8(secret).unwrap())
            .env(CHILD_POLICY_ENV, "same_uid")
            .arg("--exact")
            .arg("dbrpc_endpoint::unix_tests::cross_process_arrow_ipc_stream_with_wrap_around_backpressure")
            .arg("--nocapture")
            .spawn()
            .expect("spawn child");

        let session = server
            .accept_session(Duration::from_secs(5))
            .expect("accept child session");
        let (req_hdr, req_payload) = session
            .recv_request(Duration::from_secs(5))
            .expect("recv_request")
            .expect("request present");
        assert_eq!(req_hdr.op, DbRpcOp::Execute);
        assert_eq!(req_hdr.request_id, 777);
        assert_eq!(req_hdr.lease_slot, 3);
        assert_eq!(req_hdr.lease_generation, 9);
        assert_eq!(req_payload, b"SELECT id, payload FROM stream_test");

        let schema_bytes = b"ARROW_SCHEMA_IPC_FRAME_V1";
        session
            .send_stream_frame(
                &DbRpcStreamFrameHeader {
                    request_id: 777,
                    seq: 0,
                    flags: DBRPC_FRAME_SCHEMA,
                    payload_len: schema_bytes.len() as u32,
                },
                schema_bytes,
            )
            .expect("send schema");

        for batch_idx in 0u64..32 {
            let len = 2048 + (batch_idx as usize) * 37;
            let fill = (batch_idx as u8).wrapping_mul(7).wrapping_add(3);
            let payload = vec![fill; len];
            session
                .send_stream_frame(
                    &DbRpcStreamFrameHeader {
                        request_id: 777,
                        seq: batch_idx + 1,
                        flags: DBRPC_FRAME_ARROW_BATCH,
                        payload_len: payload.len() as u32,
                    },
                    &payload,
                )
                .expect("send batch");
        }
        session.send_eos(777, 33).expect("send eos");

        let status = child.wait().expect("wait child");
        assert!(status.success(), "child process failed: {status}");
    }

    #[test]
    fn cross_process_negative_auth_wrong_secret_and_disallowed_uid() {
        if run_child_if_requested() {
            return;
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let sock_dir = dir.path().join("neg");
        std::fs::create_dir(&sock_dir).expect("mkdir");
        std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");
        let sock_path = sock_dir.join("dbrpc.sock");

        let secret = b"expected-dbrpc-secret-key-bytes!";
        let server = DbRpcEndpointServer::bind(&sock_path, secret, DbRpcEndpointConfig::default())
            .expect("bind");

        let exe = std::env::current_exe().expect("current_exe");
        let mut bad_secret_child = Command::new(&exe)
            .env(CHILD_MODE_ENV, "expect_auth_failed")
            .env(CHILD_SOCK_ENV, &sock_path)
            .env(CHILD_SECRET_ENV, "wrong-secret-key-should-fail!!!!")
            .env(CHILD_POLICY_ENV, "same_uid")
            .arg("--exact")
            .arg("dbrpc_endpoint::unix_tests::cross_process_negative_auth_wrong_secret_and_disallowed_uid")
            .arg("--nocapture")
            .spawn()
            .expect("spawn bad secret child");

        let srv_err = server
            .accept_session(Duration::from_secs(5))
            .expect_err("wrong secret must fail");
        assert!(matches!(
            srv_err,
            DbRpcEndpointError::Attach(AttachError::AuthFailed(_))
        ));
        assert!(bad_secret_child.wait().expect("wait child").success());
        drop(server);

        // Disallowed UID via AllowUids rejects child before secret exchange or FD allocation.
        let uid_dir = dir.path().join("uid_deny");
        std::fs::create_dir(&uid_dir).expect("mkdir uid_deny");
        std::fs::set_permissions(&uid_dir, std::fs::Permissions::from_mode(0o711))
            .expect("chmod 0711");
        let uid_sock = uid_dir.join("dbrpc.sock");
        let uid_cfg = DbRpcEndpointConfig {
            policy: PeerAuthPolicy::AllowUids(vec![current_uid().wrapping_add(1)]),
            ..Default::default()
        };
        let deny_server =
            DbRpcEndpointServer::bind(&uid_sock, secret, uid_cfg).expect("bind uid deny");

        let mut uid_child = Command::new(&exe)
            .env(CHILD_MODE_ENV, "expect_auth_failed")
            .env(CHILD_SOCK_ENV, &uid_sock)
            .env(CHILD_SECRET_ENV, std::str::from_utf8(secret).unwrap())
            .env(CHILD_POLICY_ENV, "allow_self_uid")
            .arg("--exact")
            .arg("dbrpc_endpoint::unix_tests::cross_process_negative_auth_wrong_secret_and_disallowed_uid")
            .arg("--nocapture")
            .spawn()
            .expect("spawn uid deny child");

        let deny_err = deny_server
            .accept_session(Duration::from_secs(5))
            .expect_err("disallowed UID must fail");
        assert!(matches!(
            deny_err,
            DbRpcEndpointError::Attach(AttachError::AuthFailed(_))
        ));
        assert!(uid_child.wait().expect("wait uid child").success());
    }

    #[test]
    fn handshake_protocol_truncation_bad_magic_bad_version_and_zero_timeout() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock_dir = dir.path().join("proto");
        std::fs::create_dir(&sock_dir).expect("mkdir");
        std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");
        let sock_path = sock_dir.join("dbrpc.sock");

        let server =
            DbRpcEndpointServer::bind(&sock_path, b"proto-secret", DbRpcEndpointConfig::default())
                .expect("bind");

        assert!(matches!(
            server.accept_session(Duration::ZERO),
            Err(DbRpcEndpointError::Timeout)
        ));
        assert!(matches!(
            DbRpcEndpointClient::connect(
                &sock_path,
                b"proto-secret",
                PeerAuthPolicy::SameUid,
                Duration::ZERO,
            ),
            Err(DbRpcEndpointError::Timeout)
        ));

        // 1. Truncated header.
        let sock_clone = sock_path.clone();
        let t1 = std::thread::spawn(move || {
            let mut s = UnixStream::connect(&sock_clone).expect("connect");
            let _ = s.write_all(&DBRPC_ENDPOINT_MAGIC[..3]);
        });
        assert!(matches!(
            server.accept_session(Duration::from_secs(2)),
            Err(DbRpcEndpointError::Attach(AttachError::Protocol(_)))
        ));
        t1.join().unwrap();

        // 2. Bad magic.
        let sock_clone = sock_path.clone();
        let t2 = std::thread::spawn(move || {
            let mut s = UnixStream::connect(&sock_clone).expect("connect");
            let _ = s.write_all(b"NOPE\x01\x00\x04\x00");
        });
        assert!(matches!(
            server.accept_session(Duration::from_secs(2)),
            Err(DbRpcEndpointError::Protocol(_))
        ));
        t2.join().unwrap();

        // 3. Bad version.
        let sock_clone = sock_path;
        let t3 = std::thread::spawn(move || {
            let mut s = UnixStream::connect(&sock_clone).expect("connect");
            let _ = s.write_all(b"VTDR\x63\x00\x04\x00");
        });
        assert!(matches!(
            server.accept_session(Duration::from_secs(2)),
            Err(DbRpcEndpointError::Protocol(_))
        ));
        t3.join().unwrap();
    }

    #[test]
    fn send_error_frame_and_mismatched_payload_len_validation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock_dir = dir.path().join("err_frame");
        std::fs::create_dir(&sock_dir).expect("mkdir");
        std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");
        let sock_path = sock_dir.join("dbrpc.sock");
        let secret = b"err-frame-dbrpc-secret-32-bytes!";

        let server = DbRpcEndpointServer::bind(&sock_path, secret, DbRpcEndpointConfig::default())
            .expect("bind");
        let client_handle = std::thread::spawn(move || {
            DbRpcEndpointClient::connect(
                &sock_path,
                secret,
                PeerAuthPolicy::SameUid,
                Duration::from_secs(2),
            )
            .expect("connect")
        });
        let server_session = server
            .accept_session(Duration::from_secs(2))
            .expect("accept session");
        let client_session = client_handle.join().expect("join client");

        // Mismatched header.payload_len vs slice length must be rejected before enqueueing.
        let mismatch_err = server_session
            .send_stream_frame(
                &DbRpcStreamFrameHeader {
                    request_id: 99,
                    seq: 0,
                    flags: DBRPC_FRAME_ARROW_BATCH,
                    payload_len: 128,
                },
                b"short",
            )
            .expect_err("mismatched payload_len must fail");
        assert!(
            matches!(mismatch_err, DbRpcEndpointError::Protocol(ref m) if m.contains("payload_len")),
            "unexpected mismatch error: {mismatch_err:?}"
        );

        // send_error emits DBRPC_FRAME_ERROR carrying the exact UTF-8 error message.
        let err_msg = "query execution failed: division by zero";
        server_session
            .send_error(99, 1, err_msg)
            .expect("send_error");

        let (hdr, payload) = client_session
            .recv_stream_frame(Duration::from_secs(2))
            .expect("recv_stream_frame")
            .expect("error frame present");
        assert_eq!(hdr.request_id, 99);
        assert_eq!(hdr.seq, 1);
        assert_eq!(hdr.flags, DBRPC_FRAME_ERROR);
        assert_eq!(hdr.payload_len as usize, err_msg.len());
        assert_eq!(payload, err_msg.as_bytes());
    }
}
