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
