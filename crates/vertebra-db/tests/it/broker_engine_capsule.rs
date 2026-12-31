use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader, DbRpcOp};
use vertebra_db::{
    BROKER_ENGINE_ABI_VERSION, BrokerDbrpcHandler, BrokerEngineBackend, BrokerPoolBackend,
    DbRpcDecodedRequest, DbRpcEncodedResponse, DbRpcScalar, ForeignEngineCapsule, PlaceholderStyle,
    decode_dbrpc_request_frame, dispatch_dbrpc_request, encode_dbrpc_response_frame,
    encode_stale_generation_err, new_broker_engine_capsule, normalize_placeholders,
    validate_broker_savepoint_name, validate_dbrpc_request_frame,
};

struct CountingBackend {
    tag: u16,
    name: &'static str,
    drops: Arc<AtomicUsize>,
    execute_calls: Arc<AtomicUsize>,
    panic_on_op: AtomicBool,
}

impl CountingBackend {
    fn new(tag: u16, name: &'static str, drops: Arc<AtomicUsize>) -> Arc<Self> {
        Arc::new(Self {
            tag,
            name,
            drops,
            execute_calls: Arc::new(AtomicUsize::new(0)),
            panic_on_op: AtomicBool::new(false),
        })
    }
}

fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn valid_v2_execute_frame() -> Vec<u8> {
    let hdr = DbRpcHeader::new(DbRpcOp::Execute, 42, 0, 1).encode();
    let mut frame = hdr.to_vec();
    frame.extend_from_slice(&[
        0x9a, 0x02, 0x01, 0x2a, 0x00, 0x01, 0xa8, b'S', b'E', b'L', b'E', b'C', b'T', b' ', b'?',
        0x91, 0x07, 0xc0, 0x00, 0xc0,
    ]);
    frame
}

impl Drop for CountingBackend {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::AcqRel);
    }
}

impl BrokerEngineBackend for CountingBackend {
    fn dialect_tag(&self) -> u16 {
        self.tag
    }

    fn dialect_name(&self) -> &'static str {
        self.name
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        assert!(!self.panic_on_op.load(Ordering::Acquire), "boom normalize");
        normalize_placeholders(sql, PlaceholderStyle::DollarNumbered)
    }
}

impl BrokerPoolBackend for CountingBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        assert!(!self.panic_on_op.load(Ordering::Acquire), "boom open_pool");
        if dsn.starts_with("invalid://") || max_size == 0 {
            return Err(format!("invalid test DSN `{dsn}`"));
        }
        Ok(77)
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        self.execute_calls.fetch_add(1, Ordering::AcqRel);
        assert!(!self.panic_on_op.load(Ordering::Acquire), "boom execute");
        if pool_id != 77 {
            return Err(format!("unknown pool id {pool_id}"));
        }
        let req = decode_dbrpc_request_frame(frame)?;
        let resp = DbRpcEncodedResponse::ok_rows(
            req.request_id,
            1,
            vec!["val".to_string()],
            vec![vec![DbRpcScalar::Int(42)]],
        );
        Ok(encode_dbrpc_response_frame(&resp))
    }

    fn close_pool(&self, pool_id: u64) {
        assert!(!self.panic_on_op.load(Ordering::Acquire), "boom close_pool");
        let _ = pool_id;
    }
}

#[test]
fn capsule_refcount_clone_drop_balance_and_swap() {
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let backend = CountingBackend::new(91, "counting", Arc::clone(&drops));
        let capsule = new_broker_engine_capsule(backend);
        assert_eq!(capsule.abi_version, BROKER_ENGINE_ABI_VERSION);
        // SAFETY: `capsule` is live and owns an `Arc<CapsuleState>`.
        let imported1 = unsafe { ForeignEngineCapsule::from_capsule_ptr(&capsule) }
            .expect("import valid capsule");
        let imported2 = imported1.clone();
        assert_eq!(imported1.dialect_tag(), 91);
        assert_eq!(imported2.dialect_name(), "counting");
        drop(capsule);
        assert_eq!(drops.load(Ordering::Acquire), 0);
        let (norm, n) = imported1.normalize("SELECT :id").expect("normalize");
        assert_eq!(norm, "SELECT $1");
        assert_eq!(n, 1);
        drop(imported1);
        assert_eq!(drops.load(Ordering::Acquire), 0);
        drop(imported2);
    }
    assert_eq!(drops.load(Ordering::Acquire), 1);
}

#[test]
fn capsule_rejects_abi_version_mismatch_without_cloning_context() {
    let drops = Arc::new(AtomicUsize::new(0));
    let backend = CountingBackend::new(92, "mismatch_engine", Arc::clone(&drops));
    let mut capsule = new_broker_engine_capsule(backend);
    capsule.abi_version = 99;
    // SAFETY: `capsule` is a valid initialized struct with modified `abi_version`.
    let err = match unsafe { ForeignEngineCapsule::from_capsule_ptr(&capsule) } {
        Ok(_) => panic!("expected ABI mismatch error"),
        Err(err) => err,
    };
    assert!(err.contains("ABI version mismatch"), "got: {err}");
    assert!(err.contains("expected 1, got 99"), "got: {err}");
    drop(capsule);
    assert_eq!(drops.load(Ordering::Acquire), 1);
}

#[test]
fn capsule_traps_panics_across_every_extern_c_entry_point() {
    let drops = Arc::new(AtomicUsize::new(0));
    let backend = CountingBackend::new(93, "panic_engine", Arc::clone(&drops));
    let capsule = new_broker_engine_capsule(Arc::clone(&backend) as Arc<dyn BrokerPoolBackend>);
    // SAFETY: `capsule` is initialized above.
    let imported =
        unsafe { ForeignEngineCapsule::from_capsule_ptr(&capsule) }.expect("import valid capsule");
    backend.panic_on_op.store(true, Ordering::Release);

    let norm_err = imported.normalize("SELECT 1").expect_err("panic contained");
    assert!(norm_err.contains("boom normalize"), "got: {norm_err}");

    let open_err = imported
        .open_pool("postgres://localhost/db", 4)
        .expect_err("panic contained");
    assert!(open_err.contains("boom open_pool"), "got: {open_err}");

    let valid_frame = valid_v2_execute_frame();
    let exec_err = imported
        .execute(77, &valid_frame)
        .expect_err("panic contained");
    assert!(exec_err.contains("boom execute"), "got: {exec_err}");

    imported.close_pool(77);

    backend.panic_on_op.store(false, Ordering::Release);
    assert_eq!(
        imported
            .open_pool("invalid://dsn", 4)
            .expect_err("invalid dsn rejected"),
        "invalid test DSN `invalid://dsn`"
    );
    assert_eq!(
        imported
            .execute(999, &valid_frame)
            .expect_err("unknown pool rejected"),
        "unknown pool id 999"
    );
}

#[test]
fn dbrpc_v2_canonical_fixtures_and_response_encoding() {
    let frame = valid_v2_execute_frame();
    assert_eq!(
        to_hex(&frame[..23]),
        "0200012a00000000000000000000000100000000000000"
    );
    assert_eq!(
        to_hex(&frame[23..]),
        "9a02012a0001a853454c454354203f9107c000c0"
    );
    validate_dbrpc_request_frame(&frame).expect("zero-alloc validate");
    let req = decode_dbrpc_request_frame(&frame).expect("decode v2 frame");
    assert_eq!(req.version, DBRPC_VERSION);
    assert_eq!(req.op, DbRpcOp::Execute);
    assert_eq!(req.request_id, 42);
    assert_eq!(req.lease_slot, 0);
    assert_eq!(req.lease_generation, 1);
    assert_eq!(req.sql.as_deref(), Some("SELECT ?"));
    assert_eq!(req.params, vec![DbRpcScalar::Int(7)]);
    assert_eq!(req.savepoint, None);
    assert_eq!(req.chunk_rows, 0);
    assert_eq!(req.named_params, None);

    let count_ok = encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(42, 1, None));
    assert_eq!(to_hex(&count_ok), "9c2a0001c0c0c0c0c0c002c2c0");

    let rows_more = encode_dbrpc_response_frame(
        &DbRpcEncodedResponse::ok_rows(
            42,
            1,
            vec!["x".to_string()],
            vec![vec![DbRpcScalar::Int(7)]],
        )
        .with_has_more(true),
    );
    assert_eq!(
        rows_more,
        vec![
            0x9c, 0x2a, 0x00, 0x01, 0x91, 0xa1, b'x', 0x91, 0x91, 0x07, 0xc0, 0xc0, 0xc0, 0xc0,
            0x02, 0xc3, 0xc0
        ]
    );

    let err_valid_sqlstate = encode_dbrpc_response_frame(
        &DbRpcEncodedResponse::error(42, "IntegrityError", "dup")
            .with_sqlstate(Some("23505".to_string())),
    );
    assert!(err_valid_sqlstate.ends_with(&[0x02, 0xc2, 0xa5, b'2', b'3', b'5', b'0', b'5']));

    for malformed in ["2350", "235055", "2350a", "23-05", ""] {
        let err_bad_sqlstate = encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::error(42, "OperationalError", "bad")
                .with_sqlstate(Some(malformed.to_string())),
        );
        assert!(
            err_bad_sqlstate.ends_with(&[0x02, 0xc2, 0xc0]),
            "malformed SQLSTATE `{malformed}` must encode as nil"
        );
    }
}

#[test]
fn dbrpc_v2_mutated_header_fields_and_malformed_frames_never_call_backend() {
    let drops = Arc::new(AtomicUsize::new(0));
    let backend = CountingBackend::new(1, "pg_guard", Arc::clone(&drops));
    let calls = Arc::clone(&backend.execute_calls);
    let capsule = new_broker_engine_capsule(backend);
    // SAFETY: `capsule` is live and initialized.
    let imported =
        unsafe { ForeignEngineCapsule::from_capsule_ptr(&capsule) }.expect("import valid capsule");

    let base = valid_v2_execute_frame();

    // Mutate each of the 5 repeated header fields independently.
    let mut bad_version = base.clone();
    bad_version[0..2].copy_from_slice(&1u16.to_le_bytes());

    let mut bad_op = base.clone();
    bad_op[2] = DbRpcOp::Begin as u8;

    let mut bad_req_id = base.clone();
    bad_req_id[3..11].copy_from_slice(&99u64.to_le_bytes());

    let mut bad_slot = base.clone();
    bad_slot[11..15].copy_from_slice(&7u32.to_le_bytes());

    let mut bad_gen = base.clone();
    bad_gen[15..23].copy_from_slice(&9u64.to_le_bytes());

    // Truncated, trailing, legacy 9-field, mixed-bind (including empty params []), duplicate keys,
    // non-string keys, and oversized container lengths.
    let truncated = base[..base.len() - 1].to_vec();

    let mut trailing = base;
    trailing.push(0x00);

    let mut legacy_9 = DbRpcHeader::new(DbRpcOp::Execute, 42, 0, 1)
        .encode()
        .to_vec();
    legacy_9.extend_from_slice(&[0x99, 0x02, 0x01, 0x2a, 0x00, 0x01, 0xc0, 0x90, 0xc0, 0x00]);

    let mut mixed_empty_params = DbRpcHeader::new(DbRpcOp::Execute, 42, 0, 1)
        .encode()
        .to_vec();
    mixed_empty_params.extend_from_slice(&[
        0x9a, 0x02, 0x01, 0x2a, 0x00, 0x01, 0xc0, 0x90, 0xc0, 0x00, 0x80,
    ]);

    let mut dup_named = DbRpcHeader::new(DbRpcOp::Execute, 42, 0, 1)
        .encode()
        .to_vec();
    dup_named.extend_from_slice(&[
        0x9a, 0x02, 0x01, 0x2a, 0x00, 0x01, 0xc0, 0xc0, 0xc0, 0x00, 0x82, 0xa1, b'a', 0x01, 0xa1,
        b'a', 0x02,
    ]);

    let mut non_str_key = DbRpcHeader::new(DbRpcOp::Execute, 42, 0, 1)
        .encode()
        .to_vec();
    non_str_key.extend_from_slice(&[
        0x9a, 0x02, 0x01, 0x2a, 0x00, 0x01, 0xc0, 0xc0, 0xc0, 0x00, 0x81, 0x01, 0x02,
    ]);

    let mut oversized_params = DbRpcHeader::new(DbRpcOp::Execute, 42, 0, 1)
        .encode()
        .to_vec();
    oversized_params.extend_from_slice(&[
        0x9a, 0x02, 0x01, 0x2a, 0x00, 0x01, 0xc0, 0xdd, 0x00, 0x0f, 0xff, 0xff, 0xc0, 0x00, 0xc0,
    ]);

    let mut oversized_map = DbRpcHeader::new(DbRpcOp::Execute, 42, 0, 1)
        .encode()
        .to_vec();
    oversized_map.extend_from_slice(&[
        0x9a, 0x02, 0x01, 0x2a, 0x00, 0x01, 0xc0, 0xc0, 0xc0, 0x00, 0xdf, 0x00, 0x0f, 0xff, 0xff,
    ]);

    for (label, bad_frame) in [
        ("bad_version", &bad_version),
        ("bad_op", &bad_op),
        ("bad_req_id", &bad_req_id),
        ("bad_slot", &bad_slot),
        ("bad_gen", &bad_gen),
        ("truncated", &truncated),
        ("trailing", &trailing),
        ("legacy_9", &legacy_9),
        ("mixed_empty_params", &mixed_empty_params),
        ("dup_named", &dup_named),
        ("non_str_key", &non_str_key),
        ("oversized_params", &oversized_params),
        ("oversized_map", &oversized_map),
    ] {
        assert!(
            validate_dbrpc_request_frame(bad_frame).is_err(),
            "{label} must fail zero-alloc validator"
        );
        assert!(
            decode_dbrpc_request_frame(bad_frame).is_err(),
            "{label} must fail decoder"
        );
        assert!(
            imported.execute(77, bad_frame).is_err(),
            "{label} must fail ForeignEngineCapsule::execute"
        );
    }
    assert_eq!(
        calls.load(Ordering::Acquire),
        0,
        "backend execute must never be called for invalid frames"
    );

    // Named-only frame decodes cleanly and invokes backend.
    let mut named_only = DbRpcHeader::new(DbRpcOp::Execute, 42, 0, 1)
        .encode()
        .to_vec();
    named_only.extend_from_slice(&[
        0x9a, 0x02, 0x01, 0x2a, 0x00, 0x01, 0xa9, b'S', b'E', b'L', b'E', b'C', b'T', b' ', b':',
        b'a', 0xc0, 0xc0, 0x00, 0x81, 0xa1, b'a', 0x07,
    ]);
    validate_dbrpc_request_frame(&named_only).expect("named-only valid");
    let decoded_named = decode_dbrpc_request_frame(&named_only).expect("decode named-only");
    assert!(decoded_named.params.is_empty());
    assert_eq!(
        decoded_named.named_params,
        Some(BTreeMap::from([("a".to_string(), DbRpcScalar::Int(7))]))
    );
    let ok_resp = imported.execute(77, &named_only).expect("valid execute");
    assert_eq!(ok_resp[0], 0x9c);
    assert_eq!(calls.load(Ordering::Acquire), 1);
}

#[test]
fn shared_savepoint_validator_stale_err_and_dispatcher() {
    assert_eq!(validate_broker_savepoint_name(1, Some("sp_1")), Ok("sp_1"));
    assert_eq!(validate_broker_savepoint_name(1, Some("_sp")), Ok("_sp"));
    for bad in [
        None,
        Some(""),
        Some(" sp1"),
        Some("sp1 "),
        Some("1sp"),
        Some("sp;x"),
    ] {
        let err_frame = validate_broker_savepoint_name(7, bad).expect_err("invalid savepoint");
        assert_eq!(err_frame[0], 0x9c);
    }
    let too_long = "a".repeat(129);
    assert!(validate_broker_savepoint_name(7, Some(&too_long)).is_err());

    let stale = encode_stale_generation_err(11, 2, 5, 4);
    assert_eq!(stale[0], 0x9c);

    struct NoopHandler;
    impl BrokerDbrpcHandler for NoopHandler {
        fn handle_execute(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
            Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            ))
        }
        fn handle_execute_many(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
        fn handle_begin(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
        fn handle_commit(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
        fn handle_rollback(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
        fn handle_savepoint(
            &self,
            req: &DbRpcDecodedRequest,
            _name: &str,
        ) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
        fn handle_release_savepoint(
            &self,
            req: &DbRpcDecodedRequest,
            _name: &str,
        ) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
        fn handle_rollback_to_savepoint(
            &self,
            req: &DbRpcDecodedRequest,
            _name: &str,
        ) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
        fn handle_fetch_chunk(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
        fn handle_cancel(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
        fn handle_close(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
            self.handle_execute(req)
        }
    }

    let mut named_req = DbRpcHeader::new(DbRpcOp::Execute, 55, 0, 1)
        .encode()
        .to_vec();
    named_req.extend_from_slice(&[
        0x9a, 0x02, 0x01, 0x37, 0x00, 0x01, 0xa8, b'S', b'E', b'L', b'E', b'C', b'T', b' ', b'1',
        0xc0, 0xc0, 0x00, 0x81, 0xa1, b'k', 0x01,
    ]);
    let resp = dispatch_dbrpc_request(&NoopHandler, &named_req).expect("encoded error");
    assert_eq!(resp[0], 0x9c);
    assert!(
        String::from_utf8_lossy(&resp).contains("NotSupportedError"),
        "expected NotSupportedError"
    );
}

#[test]
fn generic_broker_engine_pinning_fencing_savepoints_and_arrow_paging() {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use vertebra_db::arrow_shm::ACTIVE_ARROW_SHM_REGIONS;
    use vertebra_db::broker_state::{
        BrokerArrowPage, BrokerArrowResult, BrokerDialect, BrokerExecOutcome, BrokerPinnedOp,
        GenericBrokerEngine,
    };

    fn encode_req(
        op: DbRpcOp,
        request_id: u64,
        slot: u32,
        generation: u64,
        sql: Option<&str>,
        savepoint: Option<&str>,
        chunk_rows: u64,
    ) -> Vec<u8> {
        let mut frame = DbRpcHeader::new(op, request_id, slot, generation)
            .encode()
            .to_vec();
        // 10-element MessagePack array matching DbRpcRequest:
        // [version, op, request_id, lease_slot, lease_generation, sql, params, savepoint, chunk_rows, named_params]
        frame.push(0x9a);
        frame.push(DBRPC_VERSION as u8);
        frame.push(op as u8);
        // request_id, lease_slot, lease_generation as small positive fixints (< 128)
        frame.push(request_id as u8);
        frame.push(slot as u8);
        frame.push(generation as u8);
        match sql {
            Some(s) => {
                assert!(s.len() <= 31);
                frame.push(0xa0 | (s.len() as u8));
                frame.extend_from_slice(s.as_bytes());
            }
            None => frame.push(0xc0),
        }
        frame.push(0xc0); // params = None
        match savepoint {
            Some(sp) => {
                assert!(sp.len() <= 31);
                frame.push(0xa0 | (sp.len() as u8));
                frame.extend_from_slice(sp.as_bytes());
            }
            None => frame.push(0xc0),
        }
        frame.push(chunk_rows as u8);
        frame.push(0xc0); // named_params = None
        frame
    }

    struct MockPool {
        log: Mutex<Vec<String>>,
        resets: AtomicUsize,
    }

    struct MockConn {
        id: usize,
        cancel_flag: Arc<AtomicUsize>,
    }

    struct MockDialect {
        next_conn_id: AtomicUsize,
    }

    impl BrokerDialect for MockDialect {
        type Pool = MockPool;
        type Conn = MockConn;
        type CancelToken = Arc<AtomicUsize>;
        type Error = String;

        fn dialect_tag(&self) -> u16 {
            99
        }

        fn dialect_name(&self) -> &'static str {
            "mockdb"
        }

        fn placeholder_style(&self) -> PlaceholderStyle {
            PlaceholderStyle::QuestionMark
        }

        fn open_pool(&self, _dsn: &str, _max_size: u32) -> Result<Arc<Self::Pool>, String> {
            Ok(Arc::new(MockPool {
                log: Mutex::new(Vec::new()),
                resets: AtomicUsize::new(0),
            }))
        }

        fn acquire_native(
            &self,
            pool: &Arc<Self::Pool>,
            _ctx: vertebra_db::broker_state::BrokerRequestContext,
        ) -> Result<Self::Conn, Self::Error> {
            let id = self.next_conn_id.fetch_add(1, Ordering::Relaxed) + 1;
            pool.log.lock().unwrap().push(format!("acquire:{id}"));
            Ok(MockConn {
                id,
                cancel_flag: Arc::new(AtomicUsize::new(0)),
            })
        }

        fn execute_pinned(
            &self,
            _pool: &Arc<Self::Pool>,
            conn: &mut Self::Conn,
            op: BrokerPinnedOp<'_>,
            _ctx: vertebra_db::broker_state::BrokerRequestContext,
        ) -> Result<BrokerExecOutcome, Self::Error> {
            match op {
                BrokerPinnedOp::Begin(_) => Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                }),
                BrokerPinnedOp::Execute { sql, .. } => Ok(BrokerExecOutcome::Rows {
                    rowcount: 1,
                    columns: vec!["conn_id".to_string(), "sql".to_string()],
                    rows: vec![vec![
                        DbRpcScalar::Int(conn.id as i64),
                        DbRpcScalar::Str(sql.to_string()),
                    ]],
                }),
                BrokerPinnedOp::ExecuteMany { .. } => Ok(BrokerExecOutcome::Count {
                    rowcount: 2,
                    lastrowid: None,
                }),
                BrokerPinnedOp::Commit
                | BrokerPinnedOp::Rollback
                | BrokerPinnedOp::Savepoint(_)
                | BrokerPinnedOp::ReleaseSavepoint(_)
                | BrokerPinnedOp::RollbackToSavepoint(_) => Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                }),
            }
        }

        fn reset_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn) {
            pool.resets.fetch_add(1, Ordering::AcqRel);
            pool.log.lock().unwrap().push(format!("reset:{}", conn.id));
        }

        fn cancel_handle(&self, conn: &Self::Conn) -> Option<Self::CancelToken> {
            Some(Arc::clone(&conn.cancel_flag))
        }

        fn trigger_cancel(&self, token: &Self::CancelToken) -> Result<(), Self::Error> {
            token.fetch_add(1, Ordering::AcqRel);
            Ok(())
        }

        fn classify_error(&self, _err: &Self::Error) -> (&'static str, Option<String>) {
            ("OperationalError", Some("40001".to_string()))
        }

        fn select_arrow_ipc(
            &self,
            _pool: &Arc<Self::Pool>,
            _conn: Option<&mut Self::Conn>,
            req: &DbRpcDecodedRequest,
        ) -> Result<Option<BrokerArrowResult>, Self::Error> {
            if req.chunk_rows == 0 {
                return Ok(None);
            }
            let mut pages = VecDeque::new();
            pages.push_back(BrokerArrowPage {
                ipc_bytes: b"page-one-ipc".to_vec(),
                row_count: 2,
            });
            pages.push_back(BrokerArrowPage {
                ipc_bytes: b"page-two-ipc".to_vec(),
                row_count: 1,
            });
            Ok(Some(BrokerArrowResult {
                columns: vec!["v".to_string()],
                pages,
            }))
        }
    }

    let engine = GenericBrokerEngine::new(MockDialect {
        next_conn_id: AtomicUsize::new(0),
    });
    let pool_id = engine.open_pool("mock://local", 4).expect("open_pool");

    // 1. Begin at generation 2 on slot 1.
    let begin_resp = engine
        .execute(pool_id, &encode_req(DbRpcOp::Begin, 1, 1, 2, None, None, 0))
        .expect("begin");
    assert_eq!(begin_resp[0], 0x9c);
    assert_eq!(begin_resp[2], 0); // status == 0

    // 2. Stale generation 1 must be rejected on Execute, Savepoint, Commit, and Rollback.
    for (req_id, op, sql, sp) in [
        (2, DbRpcOp::Execute, Some("SELECT 1"), None),
        (3, DbRpcOp::Savepoint, None, Some("sp1")),
        (4, DbRpcOp::Commit, None, None),
        (5, DbRpcOp::Rollback, None, None),
    ] {
        let stale = engine
            .execute(pool_id, &encode_req(op, req_id, 1, 1, sql, sp, 0))
            .expect("stale response frame");
        assert!(
            String::from_utf8_lossy(&stale).contains("stale lease generation"),
            "expected stale generation error for {op:?}"
        );
    }

    // 3. Savepoint lifecycle at generation 2 succeeds.
    for (req_id, op) in [
        (6, DbRpcOp::Savepoint),
        (7, DbRpcOp::RollbackToSavepoint),
        (8, DbRpcOp::ReleaseSavepoint),
    ] {
        let resp = engine
            .execute(
                pool_id,
                &encode_req(op, req_id, 1, 2, None, Some("sp_ok"), 0),
            )
            .expect("savepoint op");
        assert_eq!(resp[2], 0, "expected status 0 for {op:?}");
    }

    // 4. Arrow SHM paging on request_id=9: page 1 has_more=true, page 2 has_more=false.
    let page1 = engine
        .execute(
            pool_id,
            &encode_req(DbRpcOp::Execute, 9, 1, 2, Some("SELECT v"), None, 2),
        )
        .expect("arrow page 1");
    assert_eq!(page1[2], 0);
    // has_more is element 10 (second to last, before trailing sqlstate 0xc0) -> 0xc3 (true).
    assert_eq!(page1[page1.len() - 2], 0xc3);

    let page2 = engine
        .execute(
            pool_id,
            &encode_req(DbRpcOp::FetchChunk, 9, 1, 2, None, None, 2),
        )
        .expect("arrow page 2");
    assert_eq!(page2[2], 0);
    assert_eq!(page2[page2.len() - 2], 0xc2); // has_more = false

    // Exhausted cursor returns DataError.
    let exhausted = engine
        .execute(
            pool_id,
            &encode_req(DbRpcOp::FetchChunk, 9, 1, 2, None, None, 2),
        )
        .expect("exhausted cursor");
    let exhausted_text = String::from_utf8_lossy(&exhausted);
    assert!(exhausted_text.contains("DataError"));
    assert!(exhausted_text.contains("exhausted Arrow cursor"));

    // 5. Commit unpins and resets the connection; a second Commit fails with InterfaceError.
    let commit = engine
        .execute(
            pool_id,
            &encode_req(DbRpcOp::Commit, 10, 1, 2, None, None, 0),
        )
        .expect("commit");
    assert_eq!(commit[2], 0);

    let second_commit = engine
        .execute(
            pool_id,
            &encode_req(DbRpcOp::Commit, 11, 1, 2, None, None, 0),
        )
        .expect("second commit");
    let second_commit_text = String::from_utf8_lossy(&second_commit);
    assert!(second_commit_text.contains("InterfaceError"));
    assert!(second_commit_text.contains("cannot COMMIT: no transaction"));

    // 6. Close pool drains any remaining active SHM segments.
    engine.close_pool(pool_id);
    assert!(
        !ACTIVE_ARROW_SHM_REGIONS
            .iter()
            .any(|entry| entry.key().contains("vtb-mockdb-"))
    );
}

#[test]
fn generic_broker_engine_cancel_cursors_shm_cap_and_close_pool_cancel() {
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicBool;
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

    use vertebra_db::broker_state::{
        BrokerArrowPage, BrokerArrowResult, BrokerDialect, BrokerExecOutcome, BrokerPinnedOp,
        BrokerRequestContext, GenericBrokerEngine,
    };

    fn encode_req(
        op: DbRpcOp,
        request_id: u64,
        slot: u32,
        generation: u64,
        sql: Option<&str>,
        chunk_rows: u64,
    ) -> Vec<u8> {
        let mut frame = DbRpcHeader::new(op, request_id, slot, generation)
            .encode()
            .to_vec();
        frame.push(0x9a);
        frame.push(DBRPC_VERSION as u8);
        frame.push(op as u8);
        frame.push(request_id as u8);
        frame.push(slot as u8);
        frame.push(generation as u8);
        match sql {
            Some(s) => {
                assert!(s.len() <= 31);
                frame.push(0xa0 | (s.len() as u8));
                frame.extend_from_slice(s.as_bytes());
            }
            None => frame.push(0xc0),
        }
        frame.push(0xc0);
        frame.push(0xc0);
        frame.push(chunk_rows as u8);
        frame.push(0xc0);
        frame
    }

    struct CancelSignal {
        cancelled: Mutex<bool>,
        cv: Condvar,
        fail_trigger: AtomicBool,
    }

    struct TestPool {
        begin_close_called: AtomicBool,
        slow_entered: (Mutex<bool>, Condvar),
        unpinned_entered: (Mutex<bool>, Condvar),
        unpinned_release: (Mutex<bool>, Condvar),
        cleared_before_rollback: AtomicBool,
        discards: AtomicUsize,
    }

    struct TestConn {
        signal: Arc<CancelSignal>,
    }

    struct TestDialect {
        pool_ref: Mutex<Option<Arc<TestPool>>>,
        last_signal: Mutex<Option<Arc<CancelSignal>>>,
        events: Mutex<Vec<&'static str>>,
    }

    impl BrokerDialect for TestDialect {
        type Pool = TestPool;
        type Conn = TestConn;
        type CancelToken = Arc<CancelSignal>;
        type Error = String;

        fn dialect_tag(&self) -> u16 {
            101
        }

        fn dialect_name(&self) -> &'static str {
            "mockcap"
        }

        fn placeholder_style(&self) -> PlaceholderStyle {
            PlaceholderStyle::QuestionMark
        }

        fn max_active_shm_per_pool(&self) -> Option<usize> {
            Some(2)
        }

        fn open_pool(&self, _dsn: &str, _max_size: u32) -> Result<Arc<Self::Pool>, String> {
            let pool = Arc::new(TestPool {
                begin_close_called: AtomicBool::new(false),
                slow_entered: (Mutex::new(false), Condvar::new()),
                unpinned_entered: (Mutex::new(false), Condvar::new()),
                unpinned_release: (Mutex::new(false), Condvar::new()),
                cleared_before_rollback: AtomicBool::new(false),
                discards: AtomicUsize::new(0),
            });
            *self.pool_ref.lock().unwrap() = Some(Arc::clone(&pool));
            Ok(pool)
        }

        fn begin_close_pool(&self, pool: &Arc<Self::Pool>) {
            pool.begin_close_called.store(true, Ordering::Release);
            self.events.lock().unwrap().push("begin_close");
        }

        fn acquire_native(
            &self,
            _pool: &Arc<Self::Pool>,
            _ctx: BrokerRequestContext,
        ) -> Result<Self::Conn, Self::Error> {
            let signal = Arc::new(CancelSignal {
                cancelled: Mutex::new(false),
                cv: Condvar::new(),
                fail_trigger: AtomicBool::new(false),
            });
            *self.last_signal.lock().unwrap() = Some(Arc::clone(&signal));
            Ok(TestConn { signal })
        }

        fn execute_pinned(
            &self,
            pool: &Arc<Self::Pool>,
            conn: &mut Self::Conn,
            op: BrokerPinnedOp<'_>,
            _ctx: BrokerRequestContext,
        ) -> Result<BrokerExecOutcome, Self::Error> {
            match op {
                BrokerPinnedOp::Execute { sql: "ROWS", .. } => Ok(BrokerExecOutcome::Rows {
                    rowcount: 3,
                    columns: vec!["n".to_string()],
                    rows: vec![
                        vec![DbRpcScalar::Int(1)],
                        vec![DbRpcScalar::Int(2)],
                        vec![DbRpcScalar::Int(3)],
                    ],
                }),
                BrokerPinnedOp::Execute { sql: "ARROW", .. } => {
                    let mut pages = VecDeque::new();
                    pages.push_back(BrokerArrowPage {
                        ipc_bytes: b"a1".to_vec(),
                        row_count: 1,
                    });
                    pages.push_back(BrokerArrowPage {
                        ipc_bytes: b"a2".to_vec(),
                        row_count: 1,
                    });
                    Ok(BrokerExecOutcome::Arrow(BrokerArrowResult {
                        columns: vec!["n".to_string()],
                        pages,
                    }))
                }
                BrokerPinnedOp::Execute {
                    sql: "ARROW_WAIT", ..
                } => {
                    *pool.unpinned_entered.0.lock().unwrap() = true;
                    pool.unpinned_entered.1.notify_all();
                    let guard = pool.unpinned_release.0.lock().unwrap();
                    let (g, wait_res) = pool
                        .unpinned_release
                        .1
                        .wait_timeout_while(guard, Duration::from_secs(5), |r| !*r)
                        .unwrap();
                    assert!(
                        !wait_res.timed_out() && *g,
                        "timed out waiting for ARROW_WAIT release"
                    );
                    let mut pages = VecDeque::new();
                    pages.push_back(BrokerArrowPage {
                        ipc_bytes: b"late".to_vec(),
                        row_count: 1,
                    });
                    Ok(BrokerExecOutcome::Arrow(BrokerArrowResult {
                        columns: vec!["n".to_string()],
                        pages,
                    }))
                }
                BrokerPinnedOp::Execute { sql: "SLOW", .. } => {
                    *pool.slow_entered.0.lock().unwrap() = true;
                    pool.slow_entered.1.notify_all();
                    let guard = conn.signal.cancelled.lock().unwrap();
                    let (g, _) = conn
                        .signal
                        .cv
                        .wait_timeout_while(guard, Duration::from_secs(5), |c| !*c)
                        .unwrap();
                    if *g {
                        Err("cancelled".to_string())
                    } else {
                        Err("timed out waiting for close_pool cancel".to_string())
                    }
                }
                BrokerPinnedOp::Begin(Some("FAIL_BEGIN")) => Err("begin failed".to_string()),
                BrokerPinnedOp::Rollback => {
                    if !*conn.signal.cancelled.lock().unwrap() {
                        pool.cleared_before_rollback.store(true, Ordering::Release);
                    }
                    Ok(BrokerExecOutcome::Count {
                        rowcount: 0,
                        lastrowid: None,
                    })
                }
                _ => Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                }),
            }
        }

        fn reset_connection(&self, _pool: &Arc<Self::Pool>, _conn: Self::Conn) {}

        fn discard_connection(&self, pool: &Arc<Self::Pool>, _conn: Self::Conn) {
            pool.discards.fetch_add(1, Ordering::AcqRel);
        }

        fn cancel_handle(&self, conn: &Self::Conn) -> Option<Self::CancelToken> {
            Some(Arc::clone(&conn.signal))
        }

        fn trigger_cancel(&self, token: &Self::CancelToken) -> Result<(), Self::Error> {
            self.events.lock().unwrap().push("trigger_cancel");
            if token.fail_trigger.load(Ordering::Acquire) {
                return Err("kill query failed".to_string());
            }
            *token.cancelled.lock().unwrap() = true;
            token.cv.notify_all();
            Ok(())
        }

        fn clear_cancel(&self, conn: &mut Self::Conn) {
            *conn.signal.cancelled.lock().unwrap() = false;
        }

        fn cancel_request(
            &self,
            _pool: &Arc<Self::Pool>,
            _ctx: BrokerRequestContext,
        ) -> Result<(), Self::Error> {
            self.events.lock().unwrap().push("cancel_request");
            Ok(())
        }

        fn classify_error(&self, _err: &Self::Error) -> (&'static str, Option<String>) {
            ("OperationalError", None)
        }
    }

    let engine = GenericBrokerEngine::new(TestDialect {
        pool_ref: Mutex::new(None),
        last_signal: Mutex::new(None),
        events: Mutex::new(Vec::new()),
    });
    let pool_id = engine.open_pool("mock://cap", 4).unwrap();
    let pool = engine.dialect().pool_ref.lock().unwrap().clone().unwrap();

    // Failed Begin discards even when is_connection_broken returns false.
    let bad_begin = engine
        .execute(
            pool_id,
            &encode_req(DbRpcOp::Begin, 1, 0, 1, Some("FAIL_BEGIN"), 0),
        )
        .unwrap();
    assert_eq!(bad_begin[2], 1);
    assert_eq!(pool.discards.load(Ordering::Acquire), 1);

    // Exact cancel of an arrow cursor keeps a sibling row cursor (and vice versa).
    assert_eq!(
        engine
            .execute(
                pool_id,
                &encode_req(DbRpcOp::Execute, 10, 0, 0, Some("ROWS"), 1)
            )
            .unwrap()[2],
        0
    );
    assert_eq!(
        engine
            .execute(
                pool_id,
                &encode_req(DbRpcOp::Execute, 11, 0, 0, Some("ARROW"), 1)
            )
            .unwrap()[2],
        0
    );
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::Cancel, 11, 0, 0, None, 0))
            .unwrap()[2],
        0
    );
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::FetchChunk, 10, 0, 0, None, 1))
            .unwrap()[2],
        0
    );
    // Reusing request_id 10 for a Count clears the remaining row cursor.
    assert_eq!(
        engine
            .execute(
                pool_id,
                &encode_req(DbRpcOp::Execute, 10, 0, 0, Some("NOOP"), 0)
            )
            .unwrap()[2],
        0
    );
    assert_eq!(engine.active_cursor_count(), 0);

    // Exact cancel of a row cursor keeps a sibling Arrow cursor, and a missing non-zero
    // request_id does not wipe sibling cursors in either unleased or leased scope.
    assert_eq!(
        engine
            .execute(
                pool_id,
                &encode_req(DbRpcOp::Execute, 12, 0, 0, Some("ROWS"), 1)
            )
            .unwrap()[2],
        0
    );
    assert_eq!(
        engine
            .execute(
                pool_id,
                &encode_req(DbRpcOp::Execute, 13, 0, 0, Some("ARROW"), 1)
            )
            .unwrap()[2],
        0
    );
    assert_eq!(
        engine
            .execute(
                pool_id,
                &encode_req(DbRpcOp::Execute, 14, 2, 1, Some("ROWS"), 1)
            )
            .unwrap()[2],
        0
    );
    assert_eq!(
        engine
            .execute(
                pool_id,
                &encode_req(DbRpcOp::Execute, 15, 2, 1, Some("ARROW"), 1)
            )
            .unwrap()[2],
        0
    );
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::Cancel, 99, 0, 0, None, 0))
            .unwrap()[2],
        0
    );
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::Cancel, 98, 2, 1, None, 0))
            .unwrap()[2],
        0
    );
    assert_eq!(engine.active_cursor_count(), 4);
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::Cancel, 12, 0, 0, None, 0))
            .unwrap()[2],
        0
    );
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::FetchChunk, 12, 0, 0, None, 1))
            .unwrap()[2],
        1
    );
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::FetchChunk, 13, 0, 0, None, 1))
            .unwrap()[2],
        0
    );
    // request_id == 0 triggers the scope-wide fallback only within the matching scope.
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::Cancel, 0, 0, 0, None, 0))
            .unwrap()[2],
        0
    );
    assert_eq!(engine.active_cursor_count(), 2);
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::Cancel, 0, 2, 1, None, 0))
            .unwrap()[2],
        0
    );
    assert_eq!(engine.active_cursor_count(), 0);
    assert_eq!(engine.active_shm_count(), 0);

    // Active SHM cap (2) evicts oldest segment and its arrow cursor.
    for req_id in [20, 21, 22, 23] {
        assert_eq!(
            engine
                .execute(
                    pool_id,
                    &encode_req(DbRpcOp::Execute, req_id, 0, 0, Some("ARROW"), 1)
                )
                .unwrap()[2],
            0
        );
    }
    assert_eq!(engine.active_shm_count(), 2);
    assert_eq!(engine.active_cursor_count(), 2);

    // trigger_cancel error propagates, and cancel_request runs before trigger_cancel.
    assert_eq!(
        engine
            .execute(pool_id, &encode_req(DbRpcOp::Begin, 30, 1, 1, None, 0))
            .unwrap()[2],
        0
    );
    let sig = engine
        .dialect()
        .last_signal
        .lock()
        .unwrap()
        .clone()
        .unwrap();
    sig.fail_trigger.store(true, Ordering::Release);
    engine.dialect().events.lock().unwrap().clear();
    let cancel_err = engine
        .execute(pool_id, &encode_req(DbRpcOp::Cancel, 31, 1, 1, None, 0))
        .unwrap();
    assert_eq!(cancel_err[2], 1);
    assert!(String::from_utf8_lossy(&cancel_err).contains("kill query failed"));
    assert_eq!(
        *engine.dialect().events.lock().unwrap(),
        vec!["cancel_request", "trigger_cancel"]
    );
    sig.fail_trigger.store(false, Ordering::Release);

    // close_pool calls begin_close_pool and triggers pinned cancel before locking slot,
    // and an in-flight unpinned Arrow publish after close_pool does not leak SHM.
    std::thread::scope(|scope| {
        let slow = scope.spawn(|| {
            engine
                .execute(
                    pool_id,
                    &encode_req(DbRpcOp::Execute, 32, 1, 1, Some("SLOW"), 0),
                )
                .unwrap()
        });
        let late_arrow = scope.spawn(|| {
            engine.execute(
                pool_id,
                &encode_req(DbRpcOp::Execute, 33, 0, 0, Some("ARROW_WAIT"), 1),
            )
        });
        {
            let g = pool.slow_entered.0.lock().unwrap();
            let (g, wait_res) = pool
                .slow_entered
                .1
                .wait_timeout_while(g, Duration::from_secs(5), |e| !*e)
                .unwrap();
            assert!(
                !wait_res.timed_out() && *g,
                "timed out waiting for SLOW query to enter"
            );
        }
        {
            let g = pool.unpinned_entered.0.lock().unwrap();
            let (g, wait_res) = pool
                .unpinned_entered
                .1
                .wait_timeout_while(g, Duration::from_secs(5), |e| !*e)
                .unwrap();
            assert!(
                !wait_res.timed_out() && *g,
                "timed out waiting for ARROW_WAIT query to enter"
            );
        }
        engine.close_pool(pool_id);
        let slow_resp = slow.join().unwrap();
        assert!(String::from_utf8_lossy(&slow_resp).contains("cancelled"));
        *pool.unpinned_release.0.lock().unwrap() = true;
        pool.unpinned_release.1.notify_all();
        assert!(late_arrow.join().unwrap().is_err());
    });
    assert!(pool.begin_close_called.load(Ordering::Acquire));
    assert!(pool.cleared_before_rollback.load(Ordering::Acquire));
    assert_eq!(engine.active_shm_count(), 0);
    assert_eq!(engine.active_cursor_count(), 0);
}
