use std::sync::Barrier;

use _oracle::OracleBrokerBackend;
use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcOp};
use vertebra_db::BrokerPoolBackend;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, CANONICAL_ERROR_CLASSES, assert_broker_tx_pinning_contract,
    assert_broker_v2_wire_contract, decode_response, decode_response_status, encode_request_frame,
    encode_request_frame_with_named_params,
};

#[test]
fn oracle_broker_v2_wire_idle_and_generation_fencing() {
    let backend = OracleBrokerBackend::new();
    assert!(
        backend
            .open_pool("oracle://scott:tiger@127.0.0.1:1521/FREEPDB1", 0)
            .is_err()
    );
    let pool_id = backend
        .open_pool("oracle://scott:tiger@127.0.0.1:1521/FREEPDB1", 4)
        .expect("open oracle pool");

    // 1. v1 frame, trailing bytes, and header mismatch rejected before pool/worker work.
    let mut v1 = encode_request_frame(DbRpcOp::Execute, 1, 0, 1, Some("SELECT 1 FROM DUAL"), None);
    v1[0..2].copy_from_slice(&1u16.to_le_bytes());
    assert!(backend.execute(pool_id, &v1).is_err());

    let mut trailing =
        encode_request_frame(DbRpcOp::Execute, 2, 0, 1, Some("SELECT 1 FROM DUAL"), None);
    trailing.push(0x00);
    assert!(backend.execute(pool_id, &trailing).is_err());

    // 2. ROLLBACK(sp) rejected with ProgrammingError; malformed savepoints rejected with ProgrammingError.
    let rb_named = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 3, 0, 1, None, Some("sp1")),
            )
            .expect("rollback with savepoint"),
    );
    assert_eq!(rb_named.status, 1);
    assert_eq!(rb_named.version, DBRPC_VERSION);
    assert_eq!(rb_named.err_class.as_deref(), Some("ProgrammingError"));

    for (req_id, op) in [
        (4, DbRpcOp::Savepoint),
        (5, DbRpcOp::ReleaseSavepoint),
        (6, DbRpcOp::RollbackToSavepoint),
    ] {
        let bad = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(op, req_id, 0, 1, None, Some("bad-sp!")),
                )
                .expect("invalid savepoint"),
        );
        assert_eq!(bad.status, 1);
        assert_eq!(bad.err_class.as_deref(), Some("ProgrammingError"));
    }

    // 3. named_params rejected with NotSupportedError before SQL/worker dispatch.
    let named = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_named_params(
                    DbRpcOp::Execute,
                    7,
                    0,
                    1,
                    Some("SELECT :a FROM DUAL"),
                    &[("a", 1)],
                    None,
                    0,
                ),
            )
            .expect("named params"),
    );
    assert_eq!(named.status, 1);
    assert_eq!(named.err_class.as_deref(), Some("NotSupportedError"));

    // 4. Begin(gen=0) rejected; idle Rollback/Cancel/Close succeed without closing pool.
    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 8, 0, 0, None, None),
            )
            .is_err()
    );
    for (req_id, op) in [
        (9, DbRpcOp::Rollback),
        (10, DbRpcOp::Cancel),
        (11, DbRpcOp::Close),
    ] {
        let resp = decode_response(
            &backend
                .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, None, None))
                .expect("idle control"),
        );
        assert_eq!(resp.status, 0);
    }

    // Pool remains open after CLOSE (cursor-only); idle Commit/Savepoint/Release/RollbackTo fail with canonical class.
    for (req_id, op, sp) in [
        (12, DbRpcOp::Commit, None),
        (13, DbRpcOp::Savepoint, Some("sp_idle")),
        (14, DbRpcOp::ReleaseSavepoint, Some("sp_idle")),
        (15, DbRpcOp::RollbackToSavepoint, Some("sp_idle")),
    ] {
        let resp = decode_response(
            &backend
                .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, None, sp))
                .expect("idle op"),
        );
        assert_eq!(resp.status, 1);
        let cls = resp.err_class.as_deref().unwrap_or("");
        assert!(
            CANONICAL_ERROR_CLASSES.contains(&cls),
            "expected canonical PEP 249 class, got {cls:?}"
        );
    }

    // 5. Generation fencing across all ops including ReleaseSavepoint and RollbackToSavepoint.
    let bump = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 100, 0, 3, None, None),
            )
            .expect("bump high-water gen"),
    );
    assert_eq!(bump.status, 0);

    for (req_id, op, sql, sp) in [
        (101, DbRpcOp::Begin, None, None),
        (102, DbRpcOp::Execute, Some("SELECT 1 FROM DUAL"), None),
        (103, DbRpcOp::Savepoint, None, Some("sp_stale")),
        (104, DbRpcOp::ReleaseSavepoint, None, Some("sp_stale")),
        (105, DbRpcOp::RollbackToSavepoint, None, Some("sp_stale")),
        (106, DbRpcOp::Commit, None, None),
        (107, DbRpcOp::Rollback, None, None),
        (108, DbRpcOp::Cancel, None, None),
    ] {
        let stale = decode_response(
            &backend
                .execute(pool_id, &encode_request_frame(op, req_id, 0, 2, sql, sp))
                .expect("stale frame"),
        );
        assert_eq!(stale.status, 1);
        assert!(
            stale
                .err_msg
                .as_deref()
                .unwrap_or("")
                .contains("stale lease generation")
        );
    }

    // 6. Concurrent barrier-synchronized fencing across distinct slots.
    let barrier = Barrier::new(3);
    std::thread::scope(|scope| {
        for slot in [10u32, 11u32, 12u32] {
            let backend_ref = &backend;
            let barrier_ref = &barrier;
            scope.spawn(move || {
                let base = 200 + u64::from(slot) * 10;
                barrier_ref.wait();
                let bump_resp = backend_ref
                    .execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Rollback, base, slot, 5, None, None),
                    )
                    .unwrap();
                assert_eq!(decode_response_status(&bump_resp), (0, None));
                let stale_resp = backend_ref
                    .execute(
                        pool_id,
                        &encode_request_frame(
                            DbRpcOp::Execute,
                            base + 1,
                            slot,
                            4,
                            Some("SELECT 1 FROM DUAL"),
                            None,
                        ),
                    )
                    .unwrap();
                let (st, msg) = decode_response_status(&stale_resp);
                assert_ne!(st, 0);
                assert!(msg.unwrap_or_default().contains("stale lease generation"));
            });
        }
    });

    backend.close_pool(pool_id);
    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 999, 0, 0, None, None),
            )
            .is_err()
    );
}

#[test]
fn oracle_broker_live_v2_contract() {
    let Ok(dsn) = std::env::var("VERTEBRA_CONFORMANCE_ORACLE_DSN") else {
        return;
    };
    if dsn.trim().is_empty() {
        return;
    }

    let backend = OracleBrokerBackend::new();
    let pool_id = backend.open_pool(&dsn, 2).expect("open live oracle pool");
    let opts = BrokerContractOptions {
        supports_named_params: false,
        supports_savepoints: true,
        supports_release_savepoint: false,
        probe_sql: "SELECT 1 FROM DUAL",
    };
    assert_broker_v2_wire_contract(&backend, pool_id, &opts);
    assert_broker_tx_pinning_contract(&backend, pool_id, &opts);
    backend.close_pool(pool_id);
}
