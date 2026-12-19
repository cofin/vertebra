use std::io::Cursor;

use _sqlite::SqliteBrokerBackend;
use arrow_array::{Array, Int64Array, StringArray};
use arrow_ipc::reader::StreamReader;
use tempfile::NamedTempFile;
use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcOp};
use vertebra_db::BrokerPoolBackend;
use vertebra_db::arrow_shm::read_shm_arrow_frame;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, assert_broker_tx_pinning_contract, assert_broker_v2_wire_contract,
    decode_response, decode_response_status, encode_request_frame,
    encode_request_frame_with_chunk_rows, encode_request_frame_with_named_params,
};

fn read_arrow_id_opt_name(shm_name: &str) -> (Vec<String>, Vec<(i64, Option<String>)>) {
    let ipc_bytes = read_shm_arrow_frame(shm_name).expect("read SHM arrow frame");
    let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None).expect("arrow stream reader");
    let schema_cols: Vec<String> = reader
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.expect("record batch");
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column");
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name column");
        for i in 0..batch.num_rows() {
            let name = if names.is_null(i) {
                None
            } else {
                Some(names.value(i).to_string())
            };
            rows.push((ids.value(i), name));
        }
    }
    (schema_cols, rows)
}

fn read_arrow_two_ints(shm_name: &str) -> Vec<(i64, i64)> {
    let ipc_bytes = read_shm_arrow_frame(shm_name).expect("read SHM arrow frame");
    let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None).expect("arrow stream reader");
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.expect("record batch");
        let c0 = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("col 0");
        let c1 = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("col 1");
        for i in 0..batch.num_rows() {
            rows.push((c0.value(i), c1.value(i)));
        }
    }
    rows
}

fn sqlite_opts() -> BrokerContractOptions {
    BrokerContractOptions {
        supports_named_params: true,
        supports_savepoints: true,
        supports_release_savepoint: true,
        probe_sql: "SELECT 1",
    }
}

#[test]
fn sqlite_wal_and_memory_v2_wire_and_tx_pinning_contract() {
    let opts = sqlite_opts();

    // 1. WAL file pool: shared contract + savepoint rollback-to/release data isolation.
    let tmp = NamedTempFile::new().expect("temp sqlite file");
    let dsn = tmp.path().to_str().expect("utf8 path").to_string();
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(&dsn, 4).expect("open WAL pool");

    assert_broker_v2_wire_contract(&backend, pool_id, &opts);
    assert_broker_tx_pinning_contract(&backend, pool_id, &opts);

    let create = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                100,
                0,
                0,
                Some("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"),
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
            Some("INSERT INTO items VALUES (1, 'kept')"),
            None,
        ),
        (103, DbRpcOp::Savepoint, None, Some("sp1")),
        (
            104,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (2, 'rolled_back')"),
            None,
        ),
        (105, DbRpcOp::RollbackToSavepoint, None, Some("sp1")),
        (106, DbRpcOp::ReleaseSavepoint, None, Some("sp1")),
        (107, DbRpcOp::Commit, None, None),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 1, 1, sql, sp))
            .expect("pinned op");
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    let sel = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    108,
                    1,
                    1,
                    Some("SELECT id, name FROM items ORDER BY id"),
                    None,
                ),
            )
            .expect("select"),
    );
    assert_eq!(sel.status, 0);
    let shm = sel.arrow_shm.expect("shm");
    let (_, rows) = read_arrow_id_opt_name(&shm);
    assert_eq!(rows, vec![(1, Some("kept".to_string()))]);
    let close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Close, 108, 1, 1, None, None),
        )
        .expect("close cursor");
    assert_eq!(decode_response_status(&close), (0, None));
    backend.close_pool(pool_id);

    // 2. Plain :memory: pool: shared contract passes on both connection paths.
    let mem_pool = backend.open_pool(":memory:", 2).expect("open memory pool");
    assert_broker_v2_wire_contract(&backend, mem_pool, &opts);
    assert_broker_tx_pinning_contract(&backend, mem_pool, &opts);
    backend.close_pool(mem_pool);
}

#[test]
fn sqlite_broker_named_params_and_execute_many_rejection() {
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(":memory:", 2).expect("open pool");

    // Bind :b then :a while passing keys inserted in order a, b; verify values match by name.
    let raw = backend
        .execute(
            pool_id,
            &encode_request_frame_with_named_params(
                DbRpcOp::Execute,
                201,
                0,
                1,
                Some("SELECT :b AS first_val, :a AS second_val"),
                &[("a", 10), ("b", 20)],
                None,
                0,
            ),
        )
        .expect("named execute");
    let resp = decode_response(&raw);
    assert_eq!(resp.status, 0, "named execute failed: {:?}", resp.err_msg);
    let shm = resp.arrow_shm.expect("arrow_shm");
    assert_eq!(read_arrow_two_ints(&shm), vec![(20, 10)]);
    let _ = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Close, 201, 0, 1, None, None),
        )
        .expect("close");

    // EXECUTE_MANY with named_params must be rejected with NotSupportedError before SQL.
    let many_raw = backend
        .execute(
            pool_id,
            &encode_request_frame_with_named_params(
                DbRpcOp::ExecuteMany,
                202,
                0,
                1,
                Some("INSERT INTO nonexistent VALUES (:a)"),
                &[("a", 1)],
                None,
                0,
            ),
        )
        .expect("named execute_many error frame");
    let many_resp = decode_response(&many_raw);
    assert_eq!(many_resp.status, 1);
    assert_eq!(many_resp.err_class.as_deref(), Some("NotSupportedError"));

    backend.close_pool(pool_id);
}

#[test]
fn sqlite_broker_arrow_paging_and_shm_lifecycle() {
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(":memory:", 2).expect("open pool");

    for (req_id, sql) in [
        (1, "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"),
        (
            2,
            "INSERT INTO t VALUES (1, 'a'), (2, NULL), (3, 'c'), (4, 'd'), (5, NULL)",
        ),
    ] {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, req_id, 0, 0, Some(sql), None),
            )
            .expect("setup");
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    // 1. Five rows with NULLs paged 2, 2, 1.
    let p1 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    301,
                    0,
                    1,
                    Some("SELECT id, name FROM t ORDER BY id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("page 1"),
    );
    assert_eq!(p1.status, 0);
    assert_eq!(p1.version, DBRPC_VERSION);
    assert_eq!(p1.rowcount, 2);
    assert!(p1.has_more);
    let shm1 = p1.arrow_shm.expect("shm1");
    let (cols1, rows1) = read_arrow_id_opt_name(&shm1);
    assert_eq!(cols1, vec!["id", "name"]);
    assert_eq!(rows1, vec![(1, Some("a".to_string())), (2, None)]);
    assert_eq!(backend.active_shm_count(), 1);

    let p2 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    301,
                    0,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("page 2"),
    );
    assert_eq!(p2.status, 0);
    assert_eq!(p2.rowcount, 2);
    assert!(p2.has_more);
    let shm2 = p2.arrow_shm.expect("shm2");
    assert!(
        read_shm_arrow_frame(&shm1).is_err(),
        "previous SHM page must be retired on FETCH_CHUNK"
    );
    let (cols2, rows2) = read_arrow_id_opt_name(&shm2);
    assert_eq!(cols2, vec!["id", "name"]);
    assert_eq!(
        rows2,
        vec![(3, Some("c".to_string())), (4, Some("d".to_string()))]
    );
    assert_eq!(backend.active_shm_count(), 1);

    let p3 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    301,
                    0,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("page 3"),
    );
    assert_eq!(p3.status, 0);
    assert_eq!(p3.rowcount, 1);
    assert!(!p3.has_more);
    let shm3 = p3.arrow_shm.expect("shm3");
    let (cols3, rows3) = read_arrow_id_opt_name(&shm3);
    assert_eq!(cols3, vec!["id", "name"]);
    assert_eq!(rows3, vec![(5, None)]);

    // Exhausted FETCH_CHUNK returns DataError while keeping last SHM alive until CLOSE.
    let exhausted = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    301,
                    0,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("exhausted fetch"),
    );
    assert_eq!(exhausted.status, 1);
    assert_eq!(exhausted.err_class.as_deref(), Some("DataError"));
    assert!(read_shm_arrow_frame(&shm3).is_ok());

    let close301 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Close, 301, 0, 1, None, None),
            )
            .expect("close 301"),
    );
    assert_eq!(close301.status, 0);
    assert_eq!(backend.active_shm_count(), 0);

    // 2. Four rows paged 2, 2 with exact boundary has_more=false.
    let f1 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    302,
                    0,
                    1,
                    Some("SELECT id, name FROM t WHERE id <= 4 ORDER BY id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("four p1"),
    );
    assert!(f1.has_more);
    assert_eq!(f1.rowcount, 2);

    let f2 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    302,
                    0,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("four p2"),
    );
    assert!(!f2.has_more);
    assert_eq!(f2.rowcount, 2);
    let _ = backend.execute(
        pool_id,
        &encode_request_frame(DbRpcOp::Close, 302, 0, 1, None, None),
    );
    assert_eq!(backend.active_shm_count(), 0);

    // 3. Zero-row result with chunk_rows > 0 emits schema and 0 rows, released on CLOSE.
    let z = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    303,
                    0,
                    1,
                    Some("SELECT id, name FROM t WHERE id < 0"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("zero rows"),
    );
    assert_eq!(z.status, 0);
    assert_eq!(z.rowcount, 0);
    assert!(!z.has_more);
    let z_shm = z.arrow_shm.expect("zero shm");
    let (z_cols, z_rows) = read_arrow_id_opt_name(&z_shm);
    assert_eq!(z_cols, vec!["id", "name"]);
    assert!(z_rows.is_empty());
    let _ = backend.execute(
        pool_id,
        &encode_request_frame(DbRpcOp::Close, 303, 0, 1, None, None),
    );
    assert_eq!(backend.active_shm_count(), 0);

    // 4. Independent cursors: early close on cursor A does not disturb cursor B.
    let ca = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    401,
                    0,
                    1,
                    Some("SELECT id, name FROM t ORDER BY id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("cursor A"),
    );
    assert!(ca.has_more);
    let cb = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    402,
                    0,
                    1,
                    Some("SELECT id, name FROM t ORDER BY id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("cursor B"),
    );
    assert!(cb.has_more);
    assert_eq!(backend.active_shm_count(), 2);

    let _ = backend.execute(
        pool_id,
        &encode_request_frame(DbRpcOp::Close, 401, 0, 1, None, None),
    );
    assert_eq!(backend.active_shm_count(), 1);
    let fetch_a = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    401,
                    0,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("fetch closed A"),
    );
    assert_eq!(fetch_a.status, 1);
    assert_eq!(fetch_a.err_class.as_deref(), Some("DataError"));

    let fetch_b = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    402,
                    0,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("fetch B"),
    );
    assert_eq!(fetch_b.status, 0);
    assert_eq!(fetch_b.rowcount, 2);

    let _ = backend.execute(
        pool_id,
        &encode_request_frame(DbRpcOp::Cancel, 402, 0, 1, None, None),
    );
    assert_eq!(backend.active_shm_count(), 0);

    backend.close_pool(pool_id);
}
