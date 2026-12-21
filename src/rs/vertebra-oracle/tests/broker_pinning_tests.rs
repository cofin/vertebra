use std::sync::Barrier;

use _oracle::OracleBrokerBackend;
use vertebra_core::dbrpc::DbRpcOp as Op;
use vertebra_db::BrokerPoolBackend;
use vertebra_test_support::broker::{
    BrokerContractOptions, CANONICAL_ERROR_CLASSES, DecodedResponse, assert_broker_offline_fencing,
    assert_broker_tx_pinning_contract, assert_broker_v2_wire_contract, decode_response,
    decode_response_status, encode_request_frame, encode_request_frame_with_named_params,
};

fn oracle_opts() -> BrokerContractOptions {
    BrokerContractOptions {
        supports_named_params: false,
        supports_savepoints: true,
        supports_release_savepoint: false,
        probe_sql: "SELECT 1 FROM DUAL",
    }
}

fn dec(
    be: &OracleBrokerBackend,
    pool: u64,
    op: Op,
    req: u64,
    slot: u32,
    lg: u64,
    sql: Option<&str>,
    sp: Option<&str>,
) -> DecodedResponse {
    let f = encode_request_frame(op, req, slot, lg, sql, sp);
    decode_response(&be.execute(pool, &f).expect("oracle broker frame"))
}

#[test]
fn oracle_broker_v2_wire_idle_and_generation_fencing() {
    let be = OracleBrokerBackend::new();
    let dsn = "oracle://scott:tiger@127.0.0.1:1521/FREEPDB1";
    assert!(be.open_pool(dsn, 0).is_err());
    let pool = be.open_pool(dsn, 4).expect("open oracle pool");

    assert_broker_offline_fencing(&be, pool, &oracle_opts());

    for (req, op) in [(5, Op::ReleaseSavepoint), (6, Op::RollbackToSavepoint)] {
        let bad = dec(&be, pool, op, req, 0, 1, None, Some("bad-sp!"));
        assert_eq!(
            (bad.status, bad.err_class.as_deref()),
            (1, Some("ProgrammingError"))
        );
    }

    let nf = encode_request_frame_with_named_params(
        Op::Execute,
        7,
        0,
        1,
        Some("SELECT :a FROM DUAL"),
        &[("a", 1)],
        None,
        0,
    );
    let named = decode_response(&be.execute(pool, &nf).expect("named params"));
    assert_eq!(
        (named.status, named.err_class.as_deref()),
        (1, Some("NotSupportedError"))
    );

    for (req, op) in [(9, Op::Rollback), (10, Op::Cancel), (11, Op::Close)] {
        assert_eq!(dec(&be, pool, op, req, 0, 1, None, None).status, 0);
    }
    for (req, op, sp) in [
        (12, Op::Commit, None),
        (13, Op::Savepoint, Some("sp_idle")),
        (14, Op::ReleaseSavepoint, Some("sp_idle")),
        (15, Op::RollbackToSavepoint, Some("sp_idle")),
    ] {
        let r = dec(&be, pool, op, req, 0, 1, None, sp);
        assert_eq!(r.status, 1);
        assert!(CANONICAL_ERROR_CLASSES.contains(&r.err_class.as_deref().unwrap_or("")));
    }

    assert_eq!(
        dec(&be, pool, Op::Rollback, 100, 0, 3, None, None).status,
        0
    );
    for (req, op, sql, sp) in [
        (101, Op::Begin, None, None),
        (102, Op::Execute, Some("SELECT 1 FROM DUAL"), None),
        (103, Op::Savepoint, None, Some("sp_stale")),
        (104, Op::ReleaseSavepoint, None, Some("sp_stale")),
        (105, Op::RollbackToSavepoint, None, Some("sp_stale")),
        (106, Op::Commit, None, None),
        (107, Op::Rollback, None, None),
        (108, Op::Cancel, None, None),
    ] {
        let st = dec(&be, pool, op, req, 0, 2, sql, sp);
        assert_eq!(st.status, 1);
        assert!(
            st.err_msg
                .as_deref()
                .unwrap_or("")
                .contains("stale lease generation")
        );
    }

    let barrier = Barrier::new(3);
    std::thread::scope(|scope| {
        for slot in [10u32, 11u32, 12u32] {
            let (be_ref, bar_ref) = (&be, &barrier);
            scope.spawn(move || {
                let base = 200 + u64::from(slot) * 10;
                bar_ref.wait();
                let f1 = encode_request_frame(Op::Rollback, base, slot, 5, None, None);
                assert_eq!(
                    decode_response_status(&be_ref.execute(pool, &f1).unwrap()),
                    (0, None)
                );
                let f2 = encode_request_frame(
                    Op::Execute,
                    base + 1,
                    slot,
                    4,
                    Some("SELECT 1 FROM DUAL"),
                    None,
                );
                let (st, msg) = decode_response_status(&be_ref.execute(pool, &f2).unwrap());
                assert_ne!(st, 0);
                assert!(msg.unwrap_or_default().contains("stale lease generation"));
            });
        }
    });

    be.close_pool(pool);
    assert!(
        be.execute(
            pool,
            &encode_request_frame(Op::Rollback, 999, 0, 0, None, None)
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
    let be = OracleBrokerBackend::new();
    let pool = be.open_pool(&dsn, 2).expect("open live oracle pool");
    let opts = oracle_opts();
    assert_broker_v2_wire_contract(&be, pool, &opts);
    assert_broker_tx_pinning_contract(&be, pool, &opts);
    be.close_pool(pool);
}
