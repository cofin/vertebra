use std::ffi::OsStr;

use crate::env::EnvGuard;

#[test]
fn env_guard_restores_modified_and_removes_added_vars() {
    let key_existing = "VERTEBRA_TEST_SUPPORT_ENV_EXISTING";
    let key_new = "VERTEBRA_TEST_SUPPORT_ENV_NEW";

    {
        let _outer = EnvGuard::set([(key_existing, "original")]);
        assert_eq!(
            std::env::var_os(key_existing),
            Some(OsStr::new("original").to_os_string())
        );
        assert_eq!(std::env::var_os(key_new), None);
    }

    // Verify nested restoration via with_updates & remove.
    {
        let _seed = EnvGuard::set([(key_existing, "seed")]);
        assert_eq!(
            std::env::var_os(key_existing),
            Some(OsStr::new("seed").to_os_string())
        );
    }
    assert_eq!(std::env::var_os(key_existing), None);

    {
        let _g = EnvGuard::with_updates([
            (key_existing, Some("alpha")),
            (key_new, Some("beta")),
            (key_existing, Some("gamma")),
        ]);
        assert_eq!(
            std::env::var_os(key_existing),
            Some(OsStr::new("gamma").to_os_string())
        );
        assert_eq!(
            std::env::var_os(key_new),
            Some(OsStr::new("beta").to_os_string())
        );
    }
    assert_eq!(std::env::var_os(key_existing), None);
    assert_eq!(std::env::var_os(key_new), None);

    {
        let _g = EnvGuard::remove([key_existing]);
        assert_eq!(std::env::var_os(key_existing), None);
    }
}

#[cfg(feature = "tls")]
#[test]
fn tls_bundle_generates_ca_server_and_client_material() {
    let bundle = crate::tls::TestTlsBundle::generate();
    assert!(bundle.ca_cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.server_cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.server_key_pem.contains("BEGIN PRIVATE KEY"));
    assert!(bundle.client_cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.client_key_pem.contains("BEGIN PRIVATE KEY"));
    assert!(!bundle.ca_cert_der.is_empty());
    assert!(!bundle.server_cert_der.is_empty());
    assert!(!bundle.client_cert_der.is_empty());
    let _ = bundle.build_tls_acceptor();
    let _ = bundle.build_mtls_acceptor();
    let _ = bundle.build_client_config();
    let _ = bundle.build_mtls_client_config();
}

#[cfg(all(feature = "tls", feature = "loopback"))]
#[test]
fn tls_loopback_handshake_and_clean_drop() {
    use rustls::pki_types::ServerName;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::TlsConnector;

    let bundle = crate::tls::TestTlsBundle::generate();
    let acceptor = bundle.build_mtls_acceptor();

    let server = crate::loopback::LoopbackServer::start(move |stream, ctx| {
        let acceptor = acceptor.clone();
        async move {
            let Ok(mut tls_stream) = acceptor.accept(stream).await else {
                return;
            };
            ctx.events.push(ctx.conn_id, "TLS_ACCEPTED");
            let mut buf = [0u8; 4];
            if tls_stream.read_exact(&mut buf).await.is_ok() {
                ctx.events
                    .push(ctx.conn_id, format!("RX:{}", String::from_utf8_lossy(&buf)));
                let _ = tls_stream.write_all(b"PONG").await;
                let _ = tls_stream.flush().await;
            }
        }
    });

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio rt");
    let reply = rt.block_on(async {
        let connector = TlsConnector::from(bundle.build_mtls_client_config());
        let tcp = tokio::net::TcpStream::connect(server.addr())
            .await
            .expect("connect loopback");
        let server_name = ServerName::try_from("localhost".to_string()).expect("server name");
        let mut tls = connector
            .connect(server_name, tcp)
            .await
            .expect("mTLS handshake");
        tls.write_all(b"PING").await.expect("write ping");
        tls.flush().await.expect("flush ping");
        let mut out = [0u8; 4];
        tls.read_exact(&mut out).await.expect("read pong");
        out
    });

    assert_eq!(&reply, b"PONG");
    assert_eq!(server.accepts(), 1);
    assert!(server.events().count_matching(|(_, e)| e == "TLS_ACCEPTED") == 1);
    assert!(server.events().count_matching(|(_, e)| e == "RX:PING") == 1);
    drop(server);
}

#[cfg(feature = "loopback")]
#[test]
fn wire_frame_roundtrips_pg_tds_drda_tns() {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    use crate::wire::{drda, pg, scram, tds, tns};

    // PostgreSQL frame builders and SCRAM verification.
    assert_eq!(pg::frame_auth_ok(), vec![b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
    assert_eq!(
        pg::frame_ready_for_query(b'I'),
        vec![b'Z', 0, 0, 0, 5, b'I']
    );
    let err = pg::frame_error_response("42P01", "missing table", Some("detail"));
    assert_eq!(err[0], b'E');
    let err_len = u32::from_be_bytes([err[1], err[2], err[3], err[4]]) as usize;
    assert_eq!(err_len, err.len() - 1);

    let row_desc = pg::frame_row_description(&[("id", 23)]);
    assert_eq!(row_desc[0], b'T');
    let data_row = pg::frame_data_row(&[Some(b"42"), None]);
    assert_eq!(data_row[0], b'D');

    let client_first = b"n,,n=,r=clientnonce123";
    let mut sasl_init = b"SCRAM-SHA-256\0".to_vec();
    sasl_init.extend_from_slice(&(client_first.len() as u32).to_be_bytes());
    sasl_init.extend_from_slice(client_first);
    let parsed = scram::parse_sasl_initial(&sasl_init);
    assert_eq!(parsed.mechanism, "SCRAM-SHA-256");
    assert_eq!(parsed.client_nonce, "clientnonce123");

    let salt = b"somesalt";
    let iterations = 4u32;
    let password = b"secret";
    let server_first = format!(
        "r=clientnonce123servernonce,s={},i={iterations}",
        STANDARD.encode(salt)
    );
    let without_proof = format!("c={},r=clientnonce123servernonce", STANDARD.encode(b"n,,"));
    let mut u_prev = {
        let mut mac = Hmac::<Sha256>::new_from_slice(password).unwrap();
        mac.update(salt);
        mac.update(&[0, 0, 0, 1]);
        mac.finalize().into_bytes()
    };
    let mut salted = u_prev;
    for _ in 1..iterations {
        let mut mac = Hmac::<Sha256>::new_from_slice(password).unwrap();
        mac.update(&u_prev);
        u_prev = mac.finalize().into_bytes();
        for (a, b) in salted.iter_mut().zip(u_prev.iter()) {
            *a ^= *b;
        }
    }
    let client_key = {
        let mut mac = Hmac::<Sha256>::new_from_slice(&salted).unwrap();
        mac.update(b"Client Key");
        mac.finalize().into_bytes()
    };
    let stored_key = Sha256::digest(client_key);
    let auth_msg = format!(
        "{},{server_first},{without_proof}",
        parsed.client_first_bare
    );
    let client_sig = {
        let mut mac = Hmac::<Sha256>::new_from_slice(&stored_key).unwrap();
        mac.update(auth_msg.as_bytes());
        mac.finalize().into_bytes()
    };
    let mut proof = client_key;
    for (p, s) in proof.iter_mut().zip(client_sig.iter()) {
        *p ^= *s;
    }
    let client_final = format!("{without_proof},p={}", STANDARD.encode(proof));
    let server_final = scram::scram_verify_and_sign(
        password,
        &parsed,
        &server_first,
        salt,
        iterations,
        b"",
        &client_final,
    );
    assert!(server_final.starts_with("v="));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");

    // TDS round-trip.
    let mut tds_body = Vec::new();
    tds::append_loginack_token(&mut tds_body);
    tds::append_single_int_resultset(&mut tds_body, 99);
    tds::append_done_token(&mut tds_body, 0xFD, 0, 0, 1);
    let tds_pkt = tds::wrap_tds_packet(tds::PKT_TABULAR_RESULT, &tds_body);
    let (ty, decoded_tds) = rt
        .block_on(tds::read_tds_message(&mut tds_pkt.as_slice()))
        .expect("read tds");
    assert_eq!(ty, tds::PKT_TABULAR_RESULT);
    assert_eq!(decoded_tds, tds_body);

    // DRDA round-trip + SQLSTT extraction.
    let mut sqlstt_payload = vec![0u8];
    let sql = b"SELECT 1";
    sqlstt_payload.extend_from_slice(&(sql.len() as u32).to_be_bytes());
    sqlstt_payload.extend_from_slice(sql);
    let ddm = drda::pack_ddm_object(drda::CP_SQLSTT, &sqlstt_payload);
    let dss = drda::encode_request_dss(&ddm, false, 7);
    let chain = rt
        .block_on(drda::read_dss_chain(&mut dss.as_slice()))
        .expect("read drda chain");
    assert_eq!(chain.len(), 1);
    assert_eq!(chain[0].correlation_id, 7);
    assert_eq!(drda::extract_sqlstt(&chain).as_deref(), Some("SELECT 1"));
    let card = drda::sql_card(-204, "42704");
    assert_eq!(&card[5..10], b"42704");

    // TNS round-trip.
    let accept = tns::encode_tns_accept(315, 0, 8192, 65535);
    let (pkt_type, flags, payload) = rt
        .block_on(tns::read_tns_packet(&mut accept.as_slice()))
        .expect("read tns accept");
    assert_eq!(pkt_type, tns::TNS_TYPE_ACCEPT);
    assert_eq!(flags, 0);
    assert_eq!(u16::from_be_bytes([payload[0], payload[1]]), 315);

    let marker = tns::encode_tns_marker(1, 2);
    let (m_type, _, m_payload) = rt
        .block_on(tns::read_tns_packet(&mut marker.as_slice()))
        .expect("read tns marker");
    assert_eq!(m_type, tns::TNS_TYPE_MARKER);
    assert_eq!(m_payload, vec![1, 0, 2]);
}

#[cfg(feature = "proptest")]
mod proptest_tests {
    use proptest::prelude::*;

    use crate::proptest_gen::{
        arb_dbrpc_header_fields, arb_invalid_savepoint_name, arb_savepoint_name,
        arb_sql_identifier, arb_utf8_text, arb_wire_payload_bytes,
    };

    proptest! {
        #[test]
        fn sql_identifiers_and_savepoints_follow_syntax(
            ident in arb_sql_identifier(),
            sp in arb_savepoint_name(),
            bad_sp in arb_invalid_savepoint_name(),
            text in arb_utf8_text(),
            bytes in arb_wire_payload_bytes(),
            (op, req_id, slot, lease_gen) in arb_dbrpc_header_fields(),
        ) {
            prop_assert!(!ident.is_empty() && ident.len() <= 32);
            prop_assert!(!sp.is_empty() && sp.len() <= 63);
            let bad_valid = !bad_sp.is_empty()
                && bad_sp.len() <= 64
                && bad_sp.as_bytes()[0].is_ascii_alphabetic()
                && bad_sp.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
            prop_assert!(!bad_valid, "generated invalid savepoint looked valid: {bad_sp:?}");
            prop_assert!(text.len() <= 512);
            prop_assert!(bytes.len() <= 4096);
            prop_assert!((1..=9).contains(&op));
            let _ = (req_id, slot, lease_gen);
        }
    }
}

#[cfg(feature = "broker")]
mod broker_macro_tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcOp};
    use vertebra_db::{
        BrokerEngineBackend, BrokerPoolBackend, DbRpcEncodedResponse, decode_dbrpc_request_frame,
        encode_dbrpc_response_frame, encode_stale_generation_err, validate_broker_savepoint_name,
    };

    use crate::broker::{
        BrokerContractOptions, BrokerPinningFixture, CancellableFixture, FaultInjectableFixture,
        encode_request_frame,
    };

    struct SlotState {
        in_tx: bool,
        generation: u64,
        high_water_gen: u64,
        dirty: bool,
    }

    struct SlowSlotSync {
        cancelled: AtomicBool,
        released: Mutex<bool>,
        cv: Condvar,
    }

    struct MockBrokerBackend {
        slots: Mutex<HashMap<u32, SlotState>>,
        slow_slots: Mutex<HashMap<u32, Arc<SlowSlotSync>>>,
        slow_entered: AtomicUsize,
        dirty_evictions: AtomicUsize,
        cancel_hits: Mutex<Vec<u32>>,
    }

    impl MockBrokerBackend {
        fn new() -> Self {
            Self {
                slots: Mutex::new(HashMap::new()),
                slow_slots: Mutex::new(HashMap::new()),
                slow_entered: AtomicUsize::new(0),
                dirty_evictions: AtomicUsize::new(0),
                cancel_hits: Mutex::new(Vec::new()),
            }
        }

        fn err(request_id: u64, class: &str, msg: impl Into<String>) -> Vec<u8> {
            encode_dbrpc_response_frame(&DbRpcEncodedResponse {
                request_id,
                status: 1,
                rowcount: -1,
                columns: None,
                rows: None,
                arrow_shm: None,
                lastrowid: None,
                error_class: Some(class.to_string()),
                error_message: Some(msg.into()),
                version: DBRPC_VERSION,
                has_more: false,
                sqlstate: None,
            })
        }
    }

    impl BrokerEngineBackend for MockBrokerBackend {
        fn dialect_tag(&self) -> u16 {
            99
        }

        fn dialect_name(&self) -> &'static str {
            "mock"
        }

        fn normalize_statement(&self, sql: &str) -> (String, usize) {
            (sql.to_string(), 0)
        }
    }

    impl BrokerPoolBackend for MockBrokerBackend {
        fn open_pool(&self, _dsn: &str, max_size: u32) -> Result<u64, String> {
            if max_size == 0 {
                return Err("max_size must be > 0".to_string());
            }
            Ok(1)
        }

        fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
            if pool_id != 1 {
                return Err("unknown pool".to_string());
            }
            let req = decode_dbrpc_request_frame(frame)?;
            let req_id = req.request_id;
            let slot = req.lease_slot;
            let lease_gen = req.lease_generation;

            if req.op == DbRpcOp::Begin && lease_gen == 0 {
                return Err("BEGIN requires non-zero lease_generation".to_string());
            }

            if req.op == DbRpcOp::Rollback && req.savepoint.is_some() {
                return Ok(Self::err(
                    req_id,
                    "ProgrammingError",
                    "ROLLBACK does not accept a savepoint name",
                ));
            }

            if matches!(
                req.op,
                DbRpcOp::Savepoint | DbRpcOp::ReleaseSavepoint | DbRpcOp::RollbackToSavepoint
            ) && let Err(err_frame) =
                validate_broker_savepoint_name(req_id, req.savepoint.as_deref())
            {
                return Ok(err_frame);
            }

            if req.op == DbRpcOp::Execute && req.named_params.is_some() {
                return Ok(Self::err(
                    req_id,
                    "NotSupportedError",
                    "named parameters are not supported",
                ));
            }

            if req.op == DbRpcOp::Close {
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                ));
            }

            if req.op == DbRpcOp::Cancel {
                let active_gen = {
                    let guard = self.slots.lock().unwrap();
                    guard.get(&slot).map(|s| s.high_water_gen).unwrap_or(0)
                };
                if lease_gen < active_gen {
                    return Ok(encode_stale_generation_err(
                        req_id, slot, active_gen, lease_gen,
                    ));
                }
                if let Some(sync) = self.slow_slots.lock().unwrap().get(&slot).cloned() {
                    sync.cancelled.store(true, Ordering::Release);
                    *sync.released.lock().unwrap() = true;
                    sync.cv.notify_all();
                    self.cancel_hits.lock().unwrap().push(slot);
                }
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                ));
            }

            if req.op == DbRpcOp::Execute && req.sql.as_deref() == Some("SELECT SLOW_QUERY") {
                let sync = Arc::new(SlowSlotSync {
                    cancelled: AtomicBool::new(false),
                    released: Mutex::new(false),
                    cv: Condvar::new(),
                });
                self.slow_slots
                    .lock()
                    .unwrap()
                    .insert(slot, Arc::clone(&sync));
                self.slow_entered.fetch_add(1, Ordering::AcqRel);
                let mut released = sync.released.lock().unwrap();
                while !*released {
                    released = sync.cv.wait(released).unwrap();
                }
                self.slow_slots.lock().unwrap().remove(&slot);
                if sync.cancelled.load(Ordering::Acquire) {
                    return Ok(Self::err(
                        req_id,
                        "QueryCancelledError",
                        "query cancelled by broker Cancel",
                    ));
                }
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 1, None),
                ));
            }

            let mut slots = self.slots.lock().unwrap();
            let entry = slots.entry(slot).or_insert(SlotState {
                in_tx: false,
                generation: 0,
                high_water_gen: 0,
                dirty: false,
            });

            if lease_gen != 0 && lease_gen < entry.high_water_gen {
                return Ok(encode_stale_generation_err(
                    req_id,
                    slot,
                    entry.high_water_gen,
                    lease_gen,
                ));
            }

            if lease_gen > entry.high_water_gen {
                if entry.in_tx {
                    entry.in_tx = false;
                    if entry.dirty {
                        entry.dirty = false;
                        self.dirty_evictions.fetch_add(1, Ordering::AcqRel);
                    }
                }
                entry.high_water_gen = lease_gen;
                entry.generation = lease_gen;
            }

            match req.op {
                DbRpcOp::Begin => {
                    entry.in_tx = true;
                    entry.generation = lease_gen;
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    ))
                }
                DbRpcOp::Execute => {
                    if req.sql.as_deref() == Some("SELECT DROP_CONN") {
                        entry.dirty = true;
                        entry.in_tx = false;
                        self.dirty_evictions.fetch_add(1, Ordering::AcqRel);
                        return Ok(Self::err(
                            req_id,
                            "ConnectionFailure",
                            "mock connection dropped",
                        ));
                    }
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 1, None),
                    ))
                }
                DbRpcOp::Commit => {
                    if !entry.in_tx {
                        return Ok(Self::err(
                            req_id,
                            "OperationalError",
                            format!(
                                "cannot COMMIT: no transaction is in progress for lease generation {lease_gen}"
                            ),
                        ));
                    }
                    entry.in_tx = false;
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    ))
                }
                DbRpcOp::Rollback => {
                    if lease_gen != 0 {
                        entry.in_tx = false;
                    }
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    ))
                }
                DbRpcOp::Savepoint => {
                    if !entry.in_tx {
                        return Ok(Self::err(
                            req_id,
                            "OperationalError",
                            format!(
                                "cannot SAVEPOINT: no transaction is in progress for lease generation {lease_gen}"
                            ),
                        ));
                    }
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    ))
                }
                DbRpcOp::ReleaseSavepoint => {
                    if !entry.in_tx {
                        return Ok(Self::err(
                            req_id,
                            "OperationalError",
                            format!(
                                "cannot RELEASE SAVEPOINT: no transaction is in progress for lease generation {lease_gen}"
                            ),
                        ));
                    }
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    ))
                }
                DbRpcOp::RollbackToSavepoint => {
                    if !entry.in_tx {
                        return Ok(Self::err(
                            req_id,
                            "OperationalError",
                            format!(
                                "cannot ROLLBACK TO SAVEPOINT: no transaction is in progress for lease generation {lease_gen}"
                            ),
                        ));
                    }
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    ))
                }
                DbRpcOp::ExecuteMany | DbRpcOp::FetchChunk => Ok(Self::err(
                    req_id,
                    "NotSupportedError",
                    "op not implemented in mock backend",
                )),
                DbRpcOp::Cancel | DbRpcOp::Close => unreachable!(),
            }
        }

        fn close_pool(&self, _pool_id: u64) {}
    }

    struct MockFixture {
        backend: MockBrokerBackend,
        pool_id: u64,
    }

    impl BrokerPinningFixture for MockFixture {
        type Backend = MockBrokerBackend;

        fn open() -> Self {
            let backend = MockBrokerBackend::new();
            let pool_id = backend.open_pool("mock://local", 4).expect("open pool");
            Self { backend, pool_id }
        }

        fn backend(&self) -> &Self::Backend {
            &self.backend
        }

        fn pool_id(&self) -> u64 {
            self.pool_id
        }

        fn options(&self) -> BrokerContractOptions {
            BrokerContractOptions::default()
        }
    }

    impl FaultInjectableFixture for MockFixture {
        fn trigger_dirty_error(&self, pool_id: u64, slot: u32, generation: u64) -> Vec<u8> {
            self.backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        401,
                        slot,
                        generation,
                        Some("SELECT DROP_CONN"),
                        None,
                    ),
                )
                .expect("dirty error response frame")
        }

        fn assert_dirty_conn_discarded(&self) {
            assert_eq!(self.backend.dirty_evictions.load(Ordering::Acquire), 1);
        }
    }

    impl CancellableFixture for MockFixture {
        fn slow_query_sql(&self) -> &'static str {
            "SELECT SLOW_QUERY"
        }

        fn wait_slow_queries_entered(&self, count: usize) {
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.backend.slow_entered.load(Ordering::Acquire) < count {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for slow queries"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        fn release_slow_queries(&self) {
            let entries: Vec<Arc<SlowSlotSync>> = self
                .backend
                .slow_slots
                .lock()
                .unwrap()
                .values()
                .cloned()
                .collect();
            for sync in entries {
                *sync.released.lock().unwrap() = true;
                sync.cv.notify_all();
            }
        }

        fn assert_cancel_targeted_only_cancelled_slot(&self) {
            assert_eq!(*self.backend.cancel_hits.lock().unwrap(), vec![0]);
        }
    }

    crate::broker_pinning_suite!(fixture = MockFixture, dirty_conn = true, cancel = true);
}
