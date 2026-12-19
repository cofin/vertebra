use std::io::Cursor;

use _duckdb::DuckDBBrokerBackend;
use arrow_array::Int64Array;
use arrow_ipc::reader::StreamReader;
use tempfile::TempDir;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_db::arrow_shm::read_shm_arrow_frame;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, assert_broker_concurrent_slot_pinning_and_begin_race,
    assert_broker_higher_gen_eviction_contract, assert_broker_tx_pinning_contract,
    assert_broker_v2_wire_contract, decode_response, decode_response_status,
    decode_single_int_rows, encode_request_frame,
};

fn query_i64(
    backend: &DuckDBBrokerBackend,
    pool_id: u64,
    slot: u32,
    lease_gen: u64,
    sql: &str,
) -> i64 {
    let resp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 900, slot, lease_gen, Some(sql), None),
        )
        .expect("query execute");
    let rows = decode_single_int_rows(&resp);
    assert_eq!(rows.len(), 1);
    rows[0]
}

fn query_col_i64(
    backend: &DuckDBBrokerBackend,
    pool_id: u64,
    slot: u32,
    lease_gen: u64,
    sql: &str,
) -> Vec<i64> {
    let resp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 901, slot, lease_gen, Some(sql), None),
        )
        .expect("query execute");
    decode_single_int_rows(&resp)
}

#[test]
fn duckdb_broker_v2_wire_tx_pinning_and_journal_savepoints() {
    let backend = DuckDBBrokerBackend::new();
    let pool_id = backend.open_pool(":memory:", 4).expect("open pool");
    let opts = BrokerContractOptions::default();

    assert_broker_v2_wire_contract(&backend, pool_id, &opts);
    assert_broker_tx_pinning_contract(&backend, pool_id, &opts);

    // Verify canonical PEP 249 error classes for idle transaction ops and stale generation fencing.
    for (req_id, op, sp) in [
        (50, DbRpcOp::Commit, None),
        (51, DbRpcOp::Savepoint, Some("sp_idle")),
        (52, DbRpcOp::ReleaseSavepoint, Some("sp_idle")),
        (53, DbRpcOp::RollbackToSavepoint, Some("sp_idle")),
    ] {
        let resp = decode_response(
            &backend
                .execute(pool_id, &encode_request_frame(op, req_id, 4, 1, None, sp))
                .expect("idle op error frame"),
        );
        assert_eq!(resp.status, 1);
        assert_eq!(
            resp.err_class.as_deref(),
            Some("ProgrammingError"),
            "idle {op:?} must emit ProgrammingError"
        );
    }

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 54, 4, 3, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    for (req_id, op, sql, sp) in [
        (55, DbRpcOp::Begin, None, None),
        (56, DbRpcOp::Execute, Some("SELECT 1"), None),
        (57, DbRpcOp::Savepoint, None, Some("sp_stale")),
        (58, DbRpcOp::ReleaseSavepoint, None, Some("sp_stale")),
        (59, DbRpcOp::RollbackToSavepoint, None, Some("sp_stale")),
        (60, DbRpcOp::Commit, None, None),
        (61, DbRpcOp::Rollback, None, None),
        (62, DbRpcOp::Cancel, None, None),
    ] {
        let stale = decode_response(
            &backend
                .execute(pool_id, &encode_request_frame(op, req_id, 4, 1, sql, sp))
                .expect("stale op"),
        );
        assert_eq!(stale.status, 1);
        assert_eq!(
            stale.err_class.as_deref(),
            Some("OperationalError"),
            "stale {op:?} must emit OperationalError"
        );
    }
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Rollback, 63, 4, 3, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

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

fn run_lifecycle_isolation_and_fencing_suite(dsn: &str, file_path: Option<&str>) {
    let backend = DuckDBBrokerBackend::new();
    let pool_id = backend.open_pool(dsn, 4).expect("open pool");
    let opts = BrokerContractOptions::default();

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        1,
                        0,
                        0,
                        Some("CREATE TABLE items (id INT)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );

    // Interleaved MVCC isolation across slot=0 (gen=1), slot=1 (gen=1), and unleased (0, 0).
    for (req_id, slot) in [(10, 0u32), (11, 1u32)] {
        let b = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, req_id, slot, 1, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&b), (0, None));
    }
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        12,
                        0,
                        1,
                        Some("INSERT INTO items VALUES (1)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_i64(&backend, pool_id, 1, 1, "SELECT COUNT(*) FROM items"),
        0
    );
    assert_eq!(
        query_i64(&backend, pool_id, 0, 0, "SELECT COUNT(*) FROM items"),
        0
    );

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        13,
                        1,
                        1,
                        Some("INSERT INTO items VALUES (2)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 1, "SELECT id FROM items ORDER BY id"),
        vec![1]
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 1, 1, "SELECT id FROM items ORDER BY id"),
        vec![2]
    );

    // Savepoint + RollbackToSavepoint on slot=0 discards post-savepoint write without affecting slot=1.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Savepoint, 14, 0, 1, None, Some("sp1")),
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
                        15,
                        0,
                        1,
                        Some("INSERT INTO items VALUES (99)"),
                        None,
                    ),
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
                        DbRpcOp::RollbackToSavepoint,
                        16,
                        0,
                        1,
                        None,
                        Some("sp1"),
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 1, "SELECT id FROM items ORDER BY id"),
        vec![1]
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 1, 1, "SELECT id FROM items ORDER BY id"),
        vec![2]
    );

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 17, 0, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 0, "SELECT id FROM items ORDER BY id"),
        vec![1]
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 1, 1, "SELECT id FROM items ORDER BY id"),
        vec![2]
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 18, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 0, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );

    // Double Begin rolls back prior uncommitted write; bumped-gen Rollback reclaims pin.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 20, 0, 2, None, None),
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
                        21,
                        0,
                        2,
                        Some("INSERT INTO items VALUES (100)"),
                        None,
                    ),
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
                    &encode_request_frame(DbRpcOp::Begin, 22, 0, 2, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 2, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        23,
                        0,
                        2,
                        Some("INSERT INTO items VALUES (200)"),
                        None,
                    ),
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
                    &encode_request_frame(DbRpcOp::Rollback, 24, 0, 3, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 0, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );

    // Higher-gen eviction contract (Commit / Savepoint / RollbackToSavepoint) + Execute eviction.
    assert_broker_higher_gen_eviction_contract(&backend, pool_id, 0, 4, &opts);

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 70, 0, 10, None, None),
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
                        71,
                        0,
                        10,
                        Some("INSERT INTO items VALUES (301)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    let evicted_exec = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                72,
                0,
                11,
                Some("SELECT COUNT(*) FROM items"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_single_int_rows(&evicted_exec), vec![2]);

    // close_pool drains and rolls back active pinned transactions.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 80, 0, 12, None, None),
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
                        81,
                        0,
                        12,
                        Some("INSERT INTO items VALUES (400)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    backend.close_pool(pool_id);

    if let Some(path) = file_path {
        let reopened_pool = backend.open_pool(path, 2).expect("reopen file pool");
        assert_eq!(
            query_col_i64(
                &backend,
                reopened_pool,
                0,
                0,
                "SELECT id FROM items ORDER BY id"
            ),
            vec![1, 2]
        );
        backend.close_pool(reopened_pool);
    }
}

#[test]
fn duckdb_broker_memory_isolation_savepoint_and_fencing() {
    run_lifecycle_isolation_and_fencing_suite(":memory:", None);
}

#[test]
fn duckdb_broker_file_isolation_savepoint_and_fencing() {
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("pinned_broker.duckdb");
    let dsn = db_path.to_string_lossy().to_string();
    run_lifecycle_isolation_and_fencing_suite(&dsn, Some(&dsn));
}

#[test]
fn duckdb_broker_concurrent_slots_race_and_single_writer_fallback() {
    let backend = DuckDBBrokerBackend::new();
    let opts = BrokerContractOptions::default();

    // max_size = 1 exercises clone_pinned_connection fallback when clone_seed is None.
    let single_pool = backend
        .open_pool(":memory:", 1)
        .expect("open max_size=1 pool");
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    single_pool,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        100,
                        0,
                        0,
                        Some("CREATE TABLE t1 (v INT)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    single_pool,
                    &encode_request_frame(DbRpcOp::Begin, 101, 0, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    single_pool,
                    &encode_request_frame(DbRpcOp::Begin, 102, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    single_pool,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        103,
                        0,
                        1,
                        Some("INSERT INTO t1 VALUES (10)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_i64(&backend, single_pool, 1, 1, "SELECT COUNT(*) FROM t1"),
        0
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    single_pool,
                    &encode_request_frame(DbRpcOp::Commit, 104, 0, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    single_pool,
                    &encode_request_frame(DbRpcOp::Rollback, 105, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_col_i64(&backend, single_pool, 0, 0, "SELECT v FROM t1 ORDER BY v"),
        vec![10]
    );
    backend.close_pool(single_pool);

    // Concurrent multi-slot transactions and same-slot Begin generation race on max_size = 4.
    let pool_id = backend.open_pool(":memory:", 4).expect("open pool");
    assert_broker_concurrent_slot_pinning_and_begin_race(&backend, pool_id, 1, 2, 3, &opts);
    backend.close_pool(pool_id);
}

#[test]
fn duckdb_per_lease_cancel_isolates_pinned_slot_and_fences_stale_generation() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    let backend = DuckDBBrokerBackend::new();
    let pool_id = backend.open_pool(":memory:", 4).expect("open pool");

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 1, 0, 2, None, None),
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
                    &encode_request_frame(DbRpcOp::Begin, 2, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    let stale_cancel = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 3, 0, 1, None, None),
            )
            .unwrap(),
    );
    assert_eq!(stale_cancel.status, 1);
    assert_eq!(stale_cancel.err_class.as_deref(), Some("OperationalError"));
    assert!(
        stale_cancel
            .err_msg
            .as_deref()
            .unwrap_or("")
            .contains("stale lease generation")
    );

    let done = AtomicBool::new(false);
    let query_result = std::thread::scope(|scope| {
        let be_q = &backend;
        let done_q = &done;
        let handle = scope.spawn(move || {
            let resp = be_q
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        4,
                        0,
                        2,
                        Some("SELECT COUNT(*) FROM range(10000000) a, range(200) b"),
                        None,
                    ),
                )
                .unwrap();
            done_q.store(true, Ordering::Release);
            decode_response_status(&resp)
        });

        for attempt in 0u64..100 {
            if done.load(Ordering::Acquire) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
            let c_resp = backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Cancel, 100 + attempt, 0, 2, None, None),
                )
                .unwrap();
            assert_eq!(decode_response_status(&c_resp), (0, None));
        }

        handle.join().unwrap()
    });
    assert_ne!(
        query_result.0, 0,
        "per-lease Cancel must interrupt the target pinned DuckDB connection"
    );

    assert_eq!(query_i64(&backend, pool_id, 1, 1, "SELECT 42"), 42);
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 5, 1, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Rollback, 6, 0, 2, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    backend.close_pool(pool_id);
}

#[test]
fn duckdb_unpinned_cancel_does_not_cancel_active_pinned_transaction() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    let backend = DuckDBBrokerBackend::new();
    let pool_id = backend.open_pool(":memory:", 4).expect("open pool");

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 1, 0, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    let unpinned_done = AtomicBool::new(false);
    let (unpinned_res, pinned_res) = std::thread::scope(|scope| {
        let be_unpinned = &backend;
        let done_flag = &unpinned_done;
        let unpinned_handle = scope.spawn(move || {
            let resp = be_unpinned
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        2,
                        0,
                        0,
                        Some("SELECT COUNT(*) FROM range(10000000) a, range(200) b"),
                        None,
                    ),
                )
                .unwrap();
            done_flag.store(true, Ordering::Release);
            decode_response_status(&resp)
        });

        let be_pinned = &backend;
        let pinned_handle = scope.spawn(move || {
            let resp = be_pinned
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        3,
                        0,
                        1,
                        Some("SELECT SUM(i) FROM range(500000) t(i)"),
                        None,
                    ),
                )
                .unwrap();
            decode_single_int_rows(&resp)
        });

        for attempt in 0u64..100 {
            if unpinned_done.load(Ordering::Acquire) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
            let c_resp = backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Cancel, 100 + attempt, 0, 0, None, None),
                )
                .unwrap();
            assert_eq!(decode_response_status(&c_resp), (0, None));
        }

        (
            unpinned_handle.join().unwrap(),
            pinned_handle.join().unwrap(),
        )
    });

    assert_ne!(
        unpinned_res.0, 0,
        "gen=0 Cancel must interrupt the unpinned query"
    );
    assert_eq!(
        pinned_res,
        vec![124_999_750_000],
        "gen=0 Cancel must not interrupt an unrelated pinned transaction"
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 4, 0, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    backend.close_pool(pool_id);
}

#[test]
fn duckdb_large_result_arrow_spill_executes_statement_only_once() {
    let backend = DuckDBBrokerBackend::new();
    let pool_id = backend.open_pool(":memory:", 2).expect("open pool");

    let create_seq = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                1,
                0,
                0,
                Some("CREATE SEQUENCE exec_once_seq START 1"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&create_seq), (0, None));

    let resp_frame = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                2,
                0,
                0,
                Some("SELECT nextval('exec_once_seq') AS v FROM range(300)"),
                None,
            ),
        )
        .unwrap();
    let resp = decode_response(&resp_frame);
    assert_eq!((resp.status, resp.err_msg.as_deref()), (0, None));
    let shm_name = resp
        .arrow_shm
        .expect("results exceeding 256 rows must spill to Arrow SHM");
    let ipc_bytes = read_shm_arrow_frame(&shm_name).expect("read spilled Arrow SHM frame");
    let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None).expect("arrow stream reader");
    let mut values = Vec::new();
    for batch in reader {
        let batch = batch.expect("record batch");
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64 sequence column");
        for idx in 0..batch.num_rows() {
            values.push(col.value(idx));
        }
    }
    let expected: Vec<i64> = (1..=300).collect();
    assert_eq!(
        values, expected,
        "Arrow spill must convert materialized rows directly without re-executing SQL"
    );

    assert_eq!(
        query_i64(&backend, pool_id, 0, 0, "SELECT nextval('exec_once_seq')"),
        301
    );

    backend.close_pool(pool_id);
}
