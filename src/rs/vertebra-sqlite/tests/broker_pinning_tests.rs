use std::io::Cursor;
use std::sync::Barrier;

use _sqlite::SqliteBrokerBackend;
use arrow_array::{Array, Int64Array, StringArray};
use arrow_ipc::reader::StreamReader;
use tempfile::NamedTempFile;
use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcOp};
use vertebra_db::BrokerPoolBackend;
use vertebra_db::arrow_shm::read_shm_arrow_frame;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, assert_broker_concurrent_slot_pinning_and_begin_race,
    assert_broker_higher_gen_eviction_contract, assert_broker_tx_pinning_contract,
    assert_broker_v2_wire_contract, decode_response, decode_response_status, encode_request_frame,
    encode_request_frame_with_chunk_rows, encode_request_frame_with_named_params,
};

fn query_id_name_rows(
    backend: &SqliteBrokerBackend,
    pool_id: u64,
    req_id: u64,
    lease_slot: u32,
    lease_generation: u64,
    sql: &str,
) -> Vec<(i64, String)> {
    let frame = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                req_id,
                lease_slot,
                lease_generation,
                Some(sql),
                None,
            ),
        )
        .expect("execute query");
    let resp = decode_response(&frame);
    assert_eq!(
        (resp.status, resp.err_msg.as_deref()),
        (0, None),
        "query `{sql}` failed"
    );
    let shm_name = resp.arrow_shm.expect("arrow_shm present");
    let (_, opt_rows) = read_arrow_id_opt_name(&shm_name);
    let rel = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Close,
                req_id,
                lease_slot,
                lease_generation,
                None,
                None,
            ),
        )
        .expect("close cursor");
    assert_eq!(decode_response_status(&rel), (0, None));
    opt_rows
        .into_iter()
        .map(|(id, name)| (id, name.expect("non-null name")))
        .collect()
}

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

    // 5. Unpinned paged cursor on missing slot is retired on ROLLBACK(slot, g+1).
    let unpinned_miss = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    410,
                    4,
                    1,
                    Some("SELECT id, name FROM t ORDER BY id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("unpinned cursor on missing slot"),
    );
    assert_eq!(unpinned_miss.status, 0);
    assert!(unpinned_miss.has_more);
    assert_eq!(backend.active_shm_count(), 1);

    let rb_miss = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 411, 4, 2, None, None),
            )
            .expect("rollback missing slot g+1"),
    );
    assert_eq!(rb_miss.status, 0);
    assert_eq!(
        backend.active_shm_count(),
        0,
        "ROLLBACK(slot, g+1) on missing slot must retire unpinned Arrow SHM cursor"
    );

    let stale_fetch_miss = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    410,
                    4,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("fetch retired cursor"),
    );
    assert_eq!(stale_fetch_miss.status, 1);
    assert_eq!(
        stale_fetch_miss.err_class.as_deref(),
        Some("OperationalError")
    );

    // 6. Unpinned paged cursor after prior committed tx (state.entry.is_none()) is retired on ROLLBACK(slot, g+1).
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 420, 5, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Commit, 421, 5, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    let unpinned_idle = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    422,
                    5,
                    1,
                    Some("SELECT id, name FROM t ORDER BY id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("unpinned cursor after commit"),
    );
    assert_eq!(unpinned_idle.status, 0);
    assert!(unpinned_idle.has_more);
    assert_eq!(backend.active_shm_count(), 1);

    let rb_idle = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 423, 5, 2, None, None),
            )
            .expect("rollback idle slot g+1"),
    );
    assert_eq!(rb_idle.status, 0);
    assert_eq!(
        backend.active_shm_count(),
        0,
        "ROLLBACK(slot, g+1) on idle slot must retire unpinned Arrow SHM cursor"
    );

    // 7. Unpinned paged cursor on missing slot is also retired when unpinned EXECUTE(slot, g+1) arrives (WAL + :memory:).
    let unpinned_exec = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    430,
                    6,
                    1,
                    Some("SELECT id, name FROM t ORDER BY id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("unpinned cursor before execute g+1"),
    );
    assert_eq!(unpinned_exec.status, 0);
    assert_eq!(backend.active_shm_count(), 1);

    let exec_g2 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    431,
                    6,
                    2,
                    Some("INSERT INTO t VALUES (6, 'g2')"),
                    None,
                ),
            )
            .expect("unpinned execute g+1"),
    );
    assert_eq!(exec_g2.status, 0);
    assert_eq!(
        backend.active_shm_count(),
        0,
        "EXECUTE(slot, g+1) on missing slot must retire prior-generation cursor"
    );

    backend.close_pool(pool_id);

    // Also verify unpinned cursor retirement on WAL dedicated-connection path.
    let tmp = NamedTempFile::new().expect("temp sqlite file");
    let dsn = tmp.path().to_str().expect("utf8 path").to_string();
    let wal_pool = backend.open_pool(&dsn, 2).expect("open WAL pool");
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    wal_pool,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        501,
                        0,
                        0,
                        Some("CREATE TABLE tw (id INTEGER PRIMARY KEY, name TEXT)"),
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
                    wal_pool,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        502,
                        0,
                        0,
                        Some("INSERT INTO tw VALUES (1, 'a'), (2, 'b'), (3, 'c')"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    let wal_cur = decode_response(
        &backend
            .execute(
                wal_pool,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    503,
                    2,
                    1,
                    Some("SELECT id, name FROM tw ORDER BY id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("wal unpinned cursor"),
    );
    assert!(wal_cur.has_more);
    assert_eq!(backend.active_shm_count(), 1);
    let wal_exec_g2 = decode_response(
        &backend
            .execute(
                wal_pool,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    504,
                    2,
                    2,
                    Some("INSERT INTO tw VALUES (4, 'd')"),
                    None,
                ),
            )
            .expect("wal execute g+1"),
    );
    assert_eq!(wal_exec_g2.status, 0);
    assert_eq!(
        backend.active_shm_count(),
        0,
        "WAL EXECUTE(slot, g+1) on missing slot must retire prior-generation cursor"
    );
    backend.close_pool(wal_pool);
}

#[test]
fn sqlite_wal_broker_isolation_double_begin_higher_gen_eviction_and_close_rollback() {
    let tmp = NamedTempFile::new().expect("temp sqlite file");
    let dsn = tmp.path().to_str().expect("utf8 path").to_string();
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(&dsn, 4).expect("open WAL pool");
    let opts = sqlite_opts();

    assert_broker_higher_gen_eviction_contract(&backend, pool_id, 0, 6, &opts);
    assert_broker_concurrent_slot_pinning_and_begin_race(&backend, pool_id, 1, 2, 3, &opts);

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        10,
                        0,
                        0,
                        Some("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );

    // Higher-gen Execute evicts stale uncommitted pin cleanly.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 20, 4, 4, None, None),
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
                        4,
                        4,
                        Some("INSERT INTO items VALUES (4, 'gen4_evicted')"),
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
                        DbRpcOp::Execute,
                        22,
                        4,
                        5,
                        Some("INSERT INTO items VALUES (5, 'gen5_autocommit')"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            23,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id"
        ),
        vec![(5, "gen5_autocommit".to_string())]
    );

    // Double Begin on same slot/gen rolls back prior uncommitted tx cleanly.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 30, 5, 1, None, None),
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
                        31,
                        5,
                        1,
                        Some("INSERT INTO items VALUES (6, 'double_begin_lost')"),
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
                    &encode_request_frame(DbRpcOp::Begin, 32, 5, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Commit, 33, 5, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            34,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id"
        ),
        vec![(5, "gen5_autocommit".to_string())]
    );

    // Open a pinned tx and verify close_pool drains and rolls back cleanly without leaks.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 35, 6, 1, None, None),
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
                        36,
                        6,
                        1,
                        Some("INSERT INTO items VALUES (7, 'drained_on_close')"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    backend.close_pool(pool_id);
    assert_eq!(backend.active_shm_count(), 0);

    let reopened = backend.open_pool(&dsn, 2).expect("reopen WAL pool");
    assert_eq!(
        query_id_name_rows(
            &backend,
            reopened,
            40,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id",
        ),
        vec![(5, "gen5_autocommit".to_string())]
    );
    backend.close_pool(reopened);
}

#[test]
fn sqlite_plain_memory_broker_fences_writer_slot_and_generations() {
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(":memory:", 4).expect("open memory pool");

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
                        Some("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"),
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
                    &encode_request_frame(DbRpcOp::Begin, 2, 0, 1, None, None),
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
                        3,
                        0,
                        1,
                        Some("INSERT INTO items VALUES (1, 'owner_kept')"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );

    // Concurrent Begin from slot=1 must be rejected cleanly on plain :memory:.
    let other_begin = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 4, 1, 1, None, None),
        )
        .unwrap();
    assert_ne!(decode_response_status(&other_begin).0, 0);

    // Mutating unleased (0, 0) Execute must be rejected while slot=0 owns writer tx.
    let mutating_unleased = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                5,
                0,
                0,
                Some("INSERT INTO items VALUES (2, 'unleased_bad')"),
                None,
            ),
        )
        .unwrap();
    assert_ne!(decode_response_status(&mutating_unleased).0, 0);

    // Non-mutating unleased SELECT succeeds; Commit/Rollback from slot=1 cannot disrupt slot=0.
    let unleased_read = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                6,
                0,
                0,
                Some("SELECT 42 AS v, 'ok'"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&unleased_read).0, 0);
    let _ = backend.execute(
        pool_id,
        &encode_request_frame(DbRpcOp::Close, 6, 0, 0, None, None),
    );
    assert_ne!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 7, 1, 1, None, None),
                )
                .unwrap()
        )
        .0,
        0
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Rollback, 8, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    // Slot 0 Savepoint -> RollbackToSavepoint -> Commit preserves only 'owner_kept'.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Savepoint, 9, 0, 1, None, Some("sp1")),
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
                        10,
                        0,
                        1,
                        Some("INSERT INTO items VALUES (3, 'discarded')"),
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
                        11,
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
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 12, 0, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            13,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id"
        ),
        vec![(1, "owner_kept".to_string())]
    );

    // Slot=1 can Begin on :memory: and be fenced by bumped-gen Rollback(gen=2).
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 14, 1, 1, None, None),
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
                        1,
                        1,
                        Some("INSERT INTO items VALUES (4, 'rolled_back')"),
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
                    &encode_request_frame(DbRpcOp::Rollback, 16, 1, 2, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    let stale_commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 17, 1, 1, None, None),
        )
        .unwrap();
    let (st, msg) = decode_response_status(&stale_commit);
    assert_ne!(st, 0);
    assert!(msg.unwrap_or_default().contains("stale lease generation"));
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            18,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id"
        ),
        vec![(1, "owner_kept".to_string())]
    );

    backend.close_pool(pool_id);
}

#[test]
fn sqlite_shared_cache_uri_broker_pins_dedicated_connections() {
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend
        .open_pool("file:vtb_pin_shared?mode=memory&cache=shared", 4)
        .expect("open shared-cache memory pool");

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
                        Some("CREATE TABLE sc_items (id INTEGER PRIMARY KEY, name TEXT)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    for (req_id, slot) in [(2, 0u32), (3, 1u32)] {
        assert_eq!(
            decode_response_status(
                &backend
                    .execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Begin, req_id, slot, 1, None, None),
                    )
                    .unwrap()
            ),
            (0, None)
        );
    }
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        4,
                        0,
                        1,
                        Some("INSERT INTO sc_items VALUES (1, 'shared_kept')"),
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
                    &encode_request_frame(DbRpcOp::Commit, 5, 0, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Rollback, 6, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            7,
            0,
            0,
            "SELECT id, name FROM sc_items ORDER BY id",
        ),
        vec![(1, "shared_kept".to_string())]
    );

    backend.close_pool(pool_id);
}

#[test]
fn sqlite_plain_memory_failed_deferred_fk_commit_rolls_back_cleanly() {
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(":memory:", 2).expect("open memory pool");

    for (req_id, sql) in [
        (1, "PRAGMA foreign_keys = ON"),
        (2, "CREATE TABLE parents (id INTEGER PRIMARY KEY)"),
        (
            3,
            "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED)",
        ),
    ] {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, req_id, 0, 0, Some(sql), None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 4, 0, 1, None, None),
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
                        5,
                        0,
                        1,
                        Some("INSERT INTO children VALUES (1, 999)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );

    let failed_commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 6, 0, 1, None, None),
        )
        .unwrap();
    let (st, msg) = decode_response_status(&failed_commit);
    assert_ne!(st, 0, "deferred FK violation must fail on COMMIT");
    assert!(
        msg.unwrap_or_default()
            .to_ascii_lowercase()
            .contains("foreign key")
    );

    // Pool must NOT remain poisoned in an open transaction; next Begin must succeed cleanly.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 7, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    for (req_id, sql) in [
        (8, "INSERT INTO parents VALUES (10)"),
        (9, "INSERT INTO children VALUES (2, 10)"),
    ] {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, req_id, 1, 1, Some(sql), None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&resp), (0, None));
    }
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 10, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    backend.close_pool(pool_id);
}

#[test]
fn sqlite_begin_transaction_sql_variants_succeed() {
    let tmp = NamedTempFile::new().expect("temp sqlite file");
    let dsn = tmp.path().to_str().expect("utf8 path").to_string();
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(&dsn, 2).expect("open WAL pool");

    for (idx, sql) in [
        "BEGIN TRANSACTION",
        "begin transaction;",
        "BEGIN DEFERRED TRANSACTION",
        "BEGIN IMMEDIATE TRANSACTION;",
        "BEGIN EXCLUSIVE TRANSACTION",
        "BEGIN;",
    ]
    .into_iter()
    .enumerate()
    {
        let lease_gen = (idx as u64) + 1;
        let base_req = lease_gen * 10;
        let b = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, base_req, 0, lease_gen, Some(sql), None),
            )
            .unwrap();
        assert_eq!(
            decode_response_status(&b),
            (0, None),
            "Begin with `{sql}` must succeed"
        );
        let c = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Commit, base_req + 1, 0, lease_gen, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&c), (0, None));
    }

    backend.close_pool(pool_id);
}

#[test]
fn sqlite_same_gen_begin_vs_rollback_race_never_leaves_zombie_pin() {
    let tmp = NamedTempFile::new().expect("temp sqlite file");
    let dsn = tmp.path().to_str().expect("utf8 path").to_string();
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(&dsn, 4).expect("open WAL pool");

    for iter in 0u64..8 {
        let lease_gen = iter + 1;
        let barrier = Barrier::new(2);
        let begin_status = std::thread::scope(|scope| {
            let b1 = &barrier;
            let be1 = &backend;
            let h = scope.spawn(move || {
                b1.wait();
                let resp = be1
                    .execute(
                        pool_id,
                        &encode_request_frame(
                            DbRpcOp::Begin,
                            lease_gen * 10,
                            0,
                            lease_gen,
                            None,
                            None,
                        ),
                    )
                    .unwrap();
                decode_response_status(&resp).0
            });
            let b2 = &barrier;
            let be2 = &backend;
            scope.spawn(move || {
                b2.wait();
                let resp = be2
                    .execute(
                        pool_id,
                        &encode_request_frame(
                            DbRpcOp::Rollback,
                            lease_gen * 10 + 1,
                            0,
                            lease_gen,
                            None,
                            None,
                        ),
                    )
                    .unwrap();
                assert_eq!(decode_response_status(&resp), (0, None));
            });
            h.join().unwrap()
        });

        if begin_status != 0 {
            let commit_resp = backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Commit,
                        lease_gen * 10 + 2,
                        0,
                        lease_gen,
                        None,
                        None,
                    ),
                )
                .unwrap();
            assert_ne!(
                decode_response_status(&commit_resp).0,
                0,
                "rejected Begin must not leave a zombie pinned transaction"
            );
        } else {
            let rb = backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Rollback,
                        lease_gen * 10 + 3,
                        0,
                        lease_gen,
                        None,
                        None,
                    ),
                )
                .unwrap();
            assert_eq!(decode_response_status(&rb), (0, None));
        }
    }

    backend.close_pool(pool_id);
}

#[test]
fn sqlite_per_lease_cancel_isolates_pinned_slot_and_fences_stale_generation() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    let tmp = NamedTempFile::new().expect("temp sqlite file");
    let dsn = tmp.path().to_str().expect("utf8 path").to_string();
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(&dsn, 4).expect("open WAL pool");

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
                        Some(
                            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 100000000) SELECT SUM(x), 'done' FROM cnt",
                        ),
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
        "per-lease Cancel must interrupt dedicated pinned connection"
    );

    assert_eq!(
        query_id_name_rows(&backend, pool_id, 5, 1, 1, "SELECT 42, 'sibling_ok'"),
        vec![(42, "sibling_ok".to_string())]
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 6, 1, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Rollback, 7, 0, 2, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    backend.close_pool(pool_id);
}
