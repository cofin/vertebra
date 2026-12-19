use _duckdb::DuckDBBrokerBackend;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, assert_broker_tx_pinning_contract, assert_broker_v2_wire_contract,
    decode_response_status, decode_single_int_rows, encode_request_frame,
};

#[test]
fn duckdb_broker_v2_wire_tx_pinning_and_journal_savepoints() {
    let backend = DuckDBBrokerBackend::new();
    let pool_id = backend.open_pool(":memory:", 4).expect("open pool");
    let opts = BrokerContractOptions::default();

    assert_broker_v2_wire_contract(&backend, pool_id, &opts);
    assert_broker_tx_pinning_contract(&backend, pool_id, &opts);

    // Verify journal-replay savepoints actually discard rolled-back writes and keep committed ones.
    let create = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                100,
                0,
                0,
                Some("CREATE TABLE items (id BIGINT)"),
                None,
            ),
        )
        .expect("create table");
    assert_eq!(decode_response_status(&create), (0, None));

    for (req_id, op, sql, sp) in [
        (101, DbRpcOp::Begin, None, None),
        (
            102,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (1)"),
            None,
        ),
        (103, DbRpcOp::Savepoint, None, Some("sp1")),
        (
            104,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (2)"),
            None,
        ),
        (105, DbRpcOp::RollbackToSavepoint, None, Some("sp1")),
        (106, DbRpcOp::ReleaseSavepoint, None, Some("sp1")),
        (
            107,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (3)"),
            None,
        ),
        (108, DbRpcOp::Commit, None, None),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 1, 1, sql, sp))
            .expect("pinned op");
        assert_eq!(decode_response_status(&resp), (0, None), "op {op:?} failed");
    }

    let sel = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                109,
                0,
                0,
                Some("SELECT id FROM items ORDER BY id"),
                None,
            ),
        )
        .expect("select");
    assert_eq!(decode_single_int_rows(&sel), vec![1, 3]);

    // Unleased (0, 0) read does not see uncommitted writes from active pinned slot=2.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 110, 2, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        111,
                        2,
                        1,
                        Some("INSERT INTO items VALUES (99)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    let outside = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                112,
                0,
                0,
                Some("SELECT id FROM items ORDER BY id"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_single_int_rows(&outside), vec![1, 3]);

    backend.close_pool(pool_id);
}
