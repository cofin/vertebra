use std::sync::Barrier;

use _oracle::OracleBrokerBackend;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_db::dbrpc_test_codec::{decode_response_status, encode_request_frame};

#[test]
fn oracle_broker_begin_gen_zero_and_idle_contracts() {
    let backend = OracleBrokerBackend::new();
    assert!(
        backend
            .open_pool("oracle://scott:tiger@127.0.0.1:1521/FREEPDB1", 0)
            .is_err()
    );
    let pool_id = backend
        .open_pool("oracle://scott:tiger@127.0.0.1:1521/FREEPDB1", 2)
        .expect("open oracle pool");

    // Begin with gen=0 must be rejected before acquiring any worker.
    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 1, 0, 0, None, None),
            )
            .is_err()
    );

    // Idle Rollback(None) succeeds idempotently for both leased and unleased frames.
    for (req_id, slot, generation) in [(2, 0, 0), (3, 0, 1), (4, 2, 1)] {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, req_id, slot, generation, None, None),
            )
            .expect("idle rollback ok");
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    // Idle Cancel succeeds cleanly without opening a connection.
    let cancel_resp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 5, 0, 1, None, None),
        )
        .expect("idle cancel ok");
    assert_eq!(decode_response_status(&cancel_resp), (0, None));

    // Idle Commit, Savepoint, and Rollback(sp) fail cleanly without connecting.
    for (req_id, op, sp, expected) in [
        (6, DbRpcOp::Commit, None, "cannot COMMIT: no transaction"),
        (
            7,
            DbRpcOp::Savepoint,
            Some("sp_idle"),
            "cannot SAVEPOINT: no transaction",
        ),
        (
            8,
            DbRpcOp::Rollback,
            Some("sp_idle"),
            "cannot ROLLBACK TO SAVEPOINT: no transaction",
        ),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, None, sp))
            .expect("idle error frame");
        let (status, msg) = decode_response_status(&resp);
        assert_ne!(status, 0);
        assert!(msg.unwrap_or_default().contains(expected));
    }

    // Invalid savepoint identifiers fail with ORA-00900 even when idle.
    for (req_id, op) in [(9, DbRpcOp::Savepoint), (10, DbRpcOp::Rollback)] {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(op, req_id, 0, 1, None, Some("bad-sp!")),
            )
            .expect("invalid savepoint frame");
        let (status, msg) = decode_response_status(&resp);
        assert_ne!(status, 0);
        assert!(msg.unwrap_or_default().contains("ORA-00900"));
    }

    let close_resp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Close, 11, 0, 0, None, None),
        )
        .expect("close ok");
    assert_eq!(decode_response_status(&close_resp), (0, None));
    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 12, 0, 0, None, None),
            )
            .is_err()
    );
}

#[test]
fn oracle_broker_generation_fencing_and_concurrent_slots() {
    let backend = OracleBrokerBackend::new();
    let pool_id = backend
        .open_pool("oracle://scott:tiger@127.0.0.1:1521/FREEPDB1", 4)
        .expect("open oracle pool");

    // Advance slot 0 high-water generation via idle Rollback(gen=3).
    let bump = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 100, 0, 3, None, None),
        )
        .expect("bump high-water gen");
    assert_eq!(decode_response_status(&bump), (0, None));

    // All older-generation operations on slot 0 must be fenced with stale generation.
    for (req_id, op, sql, sp) in [
        (101, DbRpcOp::Begin, None, None),
        (102, DbRpcOp::Execute, Some("SELECT 1 FROM DUAL"), None),
        (103, DbRpcOp::Savepoint, None, Some("sp_stale")),
        (104, DbRpcOp::Commit, None, None),
        (105, DbRpcOp::Rollback, None, None),
        (106, DbRpcOp::Rollback, None, Some("sp_stale")),
        (107, DbRpcOp::Cancel, None, None),
    ] {
        let stale = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 2, sql, sp))
            .expect("stale frame");
        let (status, msg) = decode_response_status(&stale);
        assert_ne!(status, 0);
        assert!(msg.unwrap_or_default().contains("stale lease generation"));
    }

    // Unleased Rollback(gen=0) still succeeds idempotently without disturbing slot 0 fencing.
    let unleased_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 108, 0, 0, None, None),
        )
        .expect("unleased rollback");
    assert_eq!(decode_response_status(&unleased_rb), (0, None));

    // Slot 1 remains independent of slot 0's high-water generation.
    let slot1_idle_commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 109, 1, 1, None, None),
        )
        .expect("slot 1 idle commit");
    let (s1_status, s1_msg) = decode_response_status(&slot1_idle_commit);
    assert_ne!(s1_status, 0);
    assert!(
        s1_msg
            .unwrap_or_default()
            .contains("cannot COMMIT: no transaction")
    );

    // Concurrent barrier-synchronized fencing across distinct slots.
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
}

#[test]
fn oracle_broker_live_multi_worker_pinning() {
    let Ok(dsn) = std::env::var("VERTEBRA_CONFORMANCE_ORACLE_DSN") else {
        return;
    };
    if dsn.trim().is_empty() {
        return;
    }

    let backend = OracleBrokerBackend::new();
    let pool_id = backend.open_pool(&dsn, 2).expect("open live oracle pool");

    let setup_sql = "CREATE TABLE vtb_ora_pin_test (id NUMBER)";
    let _ = backend.execute(
        pool_id,
        &encode_request_frame(DbRpcOp::Execute, 1, 0, 0, Some(setup_sql), None),
    );
    let _ = backend.execute(
        pool_id,
        &encode_request_frame(
            DbRpcOp::Execute,
            2,
            0,
            0,
            Some("DELETE FROM vtb_ora_pin_test"),
            None,
        ),
    );
    let _ = backend.execute(
        pool_id,
        &encode_request_frame(DbRpcOp::Commit, 3, 0, 0, None, None),
    );

    // Pinned lifecycle with savepoint rollback on (slot=0, gen=1).
    for (req_id, op, sql, sp) in [
        (10, DbRpcOp::Begin, None, None),
        (
            11,
            DbRpcOp::Execute,
            Some("INSERT INTO vtb_ora_pin_test (id) VALUES (1)"),
            None,
        ),
        (12, DbRpcOp::Savepoint, None, Some("sp1")),
        (
            13,
            DbRpcOp::Execute,
            Some("INSERT INTO vtb_ora_pin_test (id) VALUES (2)"),
            None,
        ),
        (14, DbRpcOp::Rollback, None, Some("sp1")),
        (15, DbRpcOp::Commit, None, None),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, sql, sp))
            .unwrap();
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    // Interleaved multi-worker transactions on pool_size=2.
    let b1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 20, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b1), (0, None));
    let b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 21, 2, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b2), (0, None));

    let i1 = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                22,
                1,
                1,
                Some("INSERT INTO vtb_ora_pin_test (id) VALUES (10)"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&i1), (0, None));

    let r2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 23, 2, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&r2), (0, None));

    // Unleased (0, 0) runs on the now-free second worker while slot=1 stays pinned.
    let unleased = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 24, 0, 0, Some("SELECT 1 FROM DUAL"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&unleased), (0, None));

    let c1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 25, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&c1), (0, None));

    // Active pinned transaction drained on close_pool.
    let b_drain = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 30, 1, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_drain), (0, None));
    let _ = backend.execute(
        pool_id,
        &encode_request_frame(
            DbRpcOp::Execute,
            31,
            1,
            2,
            Some("DROP TABLE vtb_ora_pin_test"),
            None,
        ),
    );
    backend.close_pool(pool_id);
}
