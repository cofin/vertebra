use std::io::Cursor;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use _sqlite::SqliteBrokerBackend;
use arrow_array::{Array, Int64Array, StringArray};
use arrow_ipc::reader::StreamReader;
use tempfile::NamedTempFile;
use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcOp as Op};
use vertebra_db::BrokerPoolBackend;
use vertebra_db::arrow_shm::read_shm_arrow_frame;
use vertebra_test_support::broker::{
    BrokerContractOptions, BrokerPinningFixture, DecodedResponse,
    assert_broker_tx_pinning_contract, assert_broker_v2_wire_contract, decode_response,
    decode_response_status, encode_request_frame, encode_request_frame_with_chunk_rows,
    encode_request_frame_with_named_params,
};
use vertebra_test_support::broker_pinning_suite;

fn sqlite_opts() -> BrokerContractOptions {
    BrokerContractOptions {
        supports_named_params: true,
        supports_savepoints: true,
        supports_release_savepoint: true,
        probe_sql: "SELECT 1",
    }
}

struct SqliteSession {
    _tmp: Option<NamedTempFile>,
    be: SqliteBrokerBackend,
    pool: u64,
    next_req: AtomicU64,
}

impl SqliteSession {
    fn open_wal(size: u32) -> (Self, String) {
        let tmp = NamedTempFile::new().expect("temp sqlite file");
        let dsn = tmp.path().to_str().expect("utf8 path").to_string();
        let be = SqliteBrokerBackend::new();
        let pool = be.open_pool(&dsn, size).expect("open WAL pool");
        let s = Self {
            _tmp: Some(tmp),
            be,
            pool,
            next_req: AtomicU64::new(1),
        };
        (s, dsn)
    }
    fn open(dsn: &str, size: u32) -> Self {
        let be = SqliteBrokerBackend::new();
        let pool = be.open_pool(dsn, size).expect("open sqlite pool");
        Self {
            _tmp: None,
            be,
            pool,
            next_req: AtomicU64::new(1),
        }
    }
    fn req(&self) -> u64 {
        self.next_req.fetch_add(1, Ordering::Relaxed)
    }
    fn raw_req(
        &self,
        op: Op,
        req: u64,
        slot: u32,
        lg: u64,
        sql: Option<&str>,
        sp: Option<&str>,
    ) -> Vec<u8> {
        let f = encode_request_frame(op, req, slot, lg, sql, sp);
        self.be
            .execute(self.pool, &f)
            .expect("sqlite broker execute")
    }
    fn st(&self, op: Op, slot: u32, lg: u64, sql: Option<&str>) -> (u64, Option<String>) {
        decode_response_status(&self.raw_req(op, self.req(), slot, lg, sql, None))
    }
    fn ok_req(&self, op: Op, req: u64, slot: u32, lg: u64) {
        assert_eq!(
            decode_response_status(&self.raw_req(op, req, slot, lg, None, None)),
            (0, None)
        );
    }
    fn ok(&self, op: Op, slot: u32, lg: u64) {
        assert_eq!(self.st(op, slot, lg, None), (0, None));
    }
    fn exec(&self, slot: u32, lg: u64, q: &str) {
        assert_eq!(self.st(Op::Execute, slot, lg, Some(q)), (0, None));
    }
    fn sp(&self, op: Op, slot: u32, lg: u64, name: &str) {
        let r = self.raw_req(op, self.req(), slot, lg, None, Some(name));
        assert_eq!(decode_response_status(&r), (0, None));
    }
    fn chunk(
        &self,
        op: Op,
        req: u64,
        slot: u32,
        lg: u64,
        q: Option<&str>,
        rows: u64,
    ) -> DecodedResponse {
        let f = encode_request_frame_with_chunk_rows(op, req, slot, lg, q, None, None, rows);
        decode_response(&self.be.execute(self.pool, &f).expect("chunk execute"))
    }
    fn rows(&self, slot: u32, lg: u64, q: &str) -> Vec<(i64, String)> {
        let req = self.req();
        let resp = decode_response(&self.raw_req(Op::Execute, req, slot, lg, Some(q), None));
        assert_eq!(
            (resp.status, resp.err_msg.as_deref()),
            (0, None),
            "query `{q}`"
        );
        let (_, opt_rows) = read_id_opt_name(&resp.arrow_shm.expect("arrow_shm"));
        let close = self.raw_req(Op::Close, req, slot, lg, None, None);
        assert_eq!(decode_response_status(&close), (0, None));
        opt_rows
            .into_iter()
            .map(|(id, n)| (id, n.expect("non-null")))
            .collect()
    }
}

impl BrokerPinningFixture for SqliteSession {
    type Backend = SqliteBrokerBackend;
    fn open() -> Self {
        Self::open_wal(4).0
    }
    fn backend(&self) -> &Self::Backend {
        &self.be
    }
    fn pool_id(&self) -> u64 {
        self.pool
    }
    fn options(&self) -> BrokerContractOptions {
        sqlite_opts()
    }
}
impl Drop for SqliteSession {
    fn drop(&mut self) {
        self.be.close_pool(self.pool);
    }
}

broker_pinning_suite!(fixture = SqliteSession);

fn read_id_opt_name(shm_name: &str) -> (Vec<String>, Vec<(i64, Option<String>)>) {
    let ipc = read_shm_arrow_frame(shm_name).expect("read SHM arrow frame");
    let reader = StreamReader::try_new(Cursor::new(ipc), None).expect("arrow reader");
    let cols = reader
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut rows = Vec::new();
    for batch in reader {
        let b = batch.expect("batch");
        let ids = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id");
        let names = b
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name");
        for i in 0..b.num_rows() {
            rows.push((
                ids.value(i),
                (!names.is_null(i)).then(|| names.value(i).to_string()),
            ));
        }
    }
    (cols, rows)
}

fn read_two_ints(shm_name: &str) -> Vec<(i64, i64)> {
    let ipc = read_shm_arrow_frame(shm_name).expect("read SHM arrow frame");
    let reader = StreamReader::try_new(Cursor::new(ipc), None).expect("arrow reader");
    let mut rows = Vec::new();
    for batch in reader {
        let b = batch.expect("batch");
        let c0 = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("c0");
        let c1 = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("c1");
        rows.extend((0..b.num_rows()).map(|i| (c0.value(i), c1.value(i))));
    }
    rows
}

const ITEMS_DDL: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)";
const Q_ITEMS: &str = "SELECT id, name FROM items ORDER BY id";

#[test]
fn sqlite_wal_savepoints_and_memory_v2_contract() {
    let (s, _) = SqliteSession::open_wal(4);
    s.exec(0, 0, ITEMS_DDL);
    s.ok(Op::Begin, 1, 1);
    s.exec(1, 1, "INSERT INTO items VALUES (1, 'kept')");
    s.sp(Op::Savepoint, 1, 1, "sp1");
    s.exec(1, 1, "INSERT INTO items VALUES (2, 'rolled_back')");
    s.sp(Op::RollbackToSavepoint, 1, 1, "sp1");
    s.sp(Op::ReleaseSavepoint, 1, 1, "sp1");
    s.ok(Op::Commit, 1, 1);
    assert_eq!(s.rows(1, 1, Q_ITEMS), vec![(1, "kept".into())]);
    drop(s);

    let mem = SqliteSession::open(":memory:", 2);
    let opts = sqlite_opts();
    assert_broker_v2_wire_contract(&mem.be, mem.pool, &opts);
    assert_broker_tx_pinning_contract(&mem.be, mem.pool, &opts);
}

#[test]
fn sqlite_broker_named_params_and_execute_many_rejection() {
    let s = SqliteSession::open(":memory:", 2);
    let f1 = encode_request_frame_with_named_params(
        Op::Execute,
        201,
        0,
        1,
        Some("SELECT :b AS first_val, :a AS second_val"),
        &[("a", 10), ("b", 20)],
        None,
        0,
    );
    let r = decode_response(&s.be.execute(s.pool, &f1).expect("named execute"));
    assert_eq!(r.status, 0, "named execute failed: {:?}", r.err_msg);
    assert_eq!(read_two_ints(&r.arrow_shm.expect("shm")), vec![(20, 10)]);
    s.ok_req(Op::Close, 201, 0, 1);

    let f2 = encode_request_frame_with_named_params(
        Op::ExecuteMany,
        202,
        0,
        1,
        Some("INSERT INTO nonexistent VALUES (:a)"),
        &[("a", 1)],
        None,
        0,
    );
    let many = decode_response(&s.be.execute(s.pool, &f2).expect("named execute_many"));
    assert_eq!(
        (many.status, many.err_class.as_deref()),
        (1, Some("NotSupportedError"))
    );
}

#[test]
fn sqlite_broker_arrow_paging_and_shm_lifecycle() {
    let s = SqliteSession::open(":memory:", 2);
    let q = Some("SELECT id, name FROM t ORDER BY id");
    let cols = vec!["id".to_string(), "name".to_string()];
    s.exec(0, 0, "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)");
    s.exec(
        0,
        0,
        "INSERT INTO t VALUES (1, 'a'), (2, NULL), (3, 'c'), (4, 'd'), (5, NULL)",
    );

    // 1. Five rows with NULLs paged 2, 2, 1.
    let p1 = s.chunk(Op::Execute, 301, 0, 1, q, 2);
    assert_eq!(
        (p1.status, p1.version, p1.rowcount, p1.has_more),
        (0, DBRPC_VERSION, 2, true)
    );
    let shm1 = p1.arrow_shm.expect("shm1");
    assert_eq!(
        read_id_opt_name(&shm1),
        (cols.clone(), vec![(1, Some("a".into())), (2, None)])
    );
    assert_eq!(s.be.active_shm_count(), 1);

    let p2 = s.chunk(Op::FetchChunk, 301, 0, 1, None, 2);
    assert_eq!((p2.status, p2.rowcount, p2.has_more), (0, 2, true));
    let shm2 = p2.arrow_shm.expect("shm2");
    assert!(
        read_shm_arrow_frame(&shm1).is_err(),
        "previous SHM page must be retired"
    );
    assert_eq!(
        read_id_opt_name(&shm2),
        (
            cols.clone(),
            vec![(3, Some("c".into())), (4, Some("d".into()))]
        )
    );
    assert_eq!(s.be.active_shm_count(), 1);

    let p3 = s.chunk(Op::FetchChunk, 301, 0, 1, None, 2);
    assert_eq!((p3.status, p3.rowcount, p3.has_more), (0, 1, false));
    let shm3 = p3.arrow_shm.expect("shm3");
    assert_eq!(read_id_opt_name(&shm3), (cols.clone(), vec![(5, None)]));

    let ex = s.chunk(Op::FetchChunk, 301, 0, 1, None, 2);
    assert_eq!((ex.status, ex.err_class.as_deref()), (1, Some("DataError")));
    assert!(read_shm_arrow_frame(&shm3).is_ok());
    s.ok_req(Op::Close, 301, 0, 1);
    assert_eq!(s.be.active_shm_count(), 0);

    // 2. Four rows paged 2, 2 with exact boundary has_more=false.
    let q4 = Some("SELECT id, name FROM t WHERE id <= 4 ORDER BY id");
    let f1 = s.chunk(Op::Execute, 302, 0, 1, q4, 2);
    let f2 = s.chunk(Op::FetchChunk, 302, 0, 1, None, 2);
    assert_eq!(
        (f1.has_more, f1.rowcount, f2.has_more, f2.rowcount),
        (true, 2, false, 2)
    );
    s.ok_req(Op::Close, 302, 0, 1);
    assert_eq!(s.be.active_shm_count(), 0);

    // 3. Zero-row result emits schema and 0 rows, released on CLOSE.
    let q0 = Some("SELECT id, name FROM t WHERE id < 0");
    let z = s.chunk(Op::Execute, 303, 0, 1, q0, 2);
    assert_eq!((z.status, z.rowcount, z.has_more), (0, 0, false));
    assert_eq!(
        read_id_opt_name(&z.arrow_shm.expect("zero shm")),
        (cols, vec![])
    );
    s.ok_req(Op::Close, 303, 0, 1);
    assert_eq!(s.be.active_shm_count(), 0);

    // 4. Independent cursors: early close on A does not disturb B.
    assert!(s.chunk(Op::Execute, 401, 0, 1, q, 2).has_more);
    assert!(s.chunk(Op::Execute, 402, 0, 1, q, 2).has_more);
    assert_eq!(s.be.active_shm_count(), 2);
    s.ok_req(Op::Close, 401, 0, 1);
    assert_eq!(s.be.active_shm_count(), 1);
    let fa = s.chunk(Op::FetchChunk, 401, 0, 1, None, 2);
    let fb = s.chunk(Op::FetchChunk, 402, 0, 1, None, 2);
    assert_eq!((fa.status, fa.err_class.as_deref()), (1, Some("DataError")));
    assert_eq!((fb.status, fb.rowcount), (0, 2));
    s.ok_req(Op::Cancel, 402, 0, 1);
    assert_eq!(s.be.active_shm_count(), 0);

    // 5-7. Unpinned paged cursor retirement on ROLLBACK(slot, g+1) and EXECUTE(slot, g+1).
    assert!(s.chunk(Op::Execute, 410, 4, 1, q, 2).has_more);
    assert_eq!(s.be.active_shm_count(), 1);
    s.ok(Op::Rollback, 4, 2);
    assert_eq!(s.be.active_shm_count(), 0);
    let sf = s.chunk(Op::FetchChunk, 410, 4, 1, None, 2);
    assert_eq!(
        (sf.status, sf.err_class.as_deref()),
        (1, Some("OperationalError"))
    );

    s.ok(Op::Begin, 5, 1);
    s.ok(Op::Commit, 5, 1);
    assert!(s.chunk(Op::Execute, 422, 5, 1, q, 2).has_more);
    assert_eq!(s.be.active_shm_count(), 1);
    s.ok(Op::Rollback, 5, 2);
    assert_eq!(s.be.active_shm_count(), 0);

    assert_eq!(s.chunk(Op::Execute, 430, 6, 1, q, 2).status, 0);
    assert_eq!(s.be.active_shm_count(), 1);
    s.exec(6, 2, "INSERT INTO t VALUES (6, 'g2')");
    assert_eq!(s.be.active_shm_count(), 0);
    drop(s);

    // WAL dedicated-connection unpinned cursor retirement.
    let (sw, _) = SqliteSession::open_wal(2);
    sw.exec(0, 0, "CREATE TABLE tw (id INTEGER PRIMARY KEY, name TEXT)");
    sw.exec(0, 0, "INSERT INTO tw VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    let qw = Some("SELECT id, name FROM tw ORDER BY id");
    assert!(sw.chunk(Op::Execute, 503, 2, 1, qw, 2).has_more);
    assert_eq!(sw.be.active_shm_count(), 1);
    sw.exec(2, 2, "INSERT INTO tw VALUES (4, 'd')");
    assert_eq!(sw.be.active_shm_count(), 0);
}

#[test]
fn sqlite_wal_broker_higher_gen_execute_double_begin_and_close_rollback() {
    let (mut s, dsn) = SqliteSession::open_wal(4);
    let expected = vec![(5, "gen5_autocommit".to_string())];

    s.exec(0, 0, ITEMS_DDL);
    s.ok(Op::Begin, 4, 4);
    s.exec(4, 4, "INSERT INTO items VALUES (4, 'gen4_evicted')");
    s.exec(4, 5, "INSERT INTO items VALUES (5, 'gen5_autocommit')");
    assert_eq!(s.rows(0, 0, Q_ITEMS), expected);

    s.ok(Op::Begin, 5, 1);
    s.exec(5, 1, "INSERT INTO items VALUES (6, 'double_begin_lost')");
    s.ok(Op::Begin, 5, 1);
    s.ok(Op::Commit, 5, 1);
    assert_eq!(s.rows(0, 0, Q_ITEMS), expected);

    s.ok(Op::Begin, 6, 1);
    s.exec(6, 1, "INSERT INTO items VALUES (7, 'drained_on_close')");
    let tmp = s._tmp.take();
    s.be.close_pool(s.pool);
    assert_eq!(s.be.active_shm_count(), 0);

    let sr = SqliteSession::open(&dsn, 2);
    assert_eq!(sr.rows(0, 0, Q_ITEMS), expected);
    drop(sr);
    drop(tmp);
}

#[test]
fn sqlite_plain_memory_broker_fences_writer_slot_and_generations() {
    let s = SqliteSession::open(":memory:", 4);
    s.exec(0, 0, ITEMS_DDL);
    s.ok(Op::Begin, 0, 1);
    s.exec(0, 1, "INSERT INTO items VALUES (1, 'owner_kept')");

    assert_ne!(s.st(Op::Begin, 1, 1, None).0, 0);
    let bad_ins = Some("INSERT INTO items VALUES (2, 'bad')");
    assert_ne!(s.st(Op::Execute, 0, 0, bad_ins).0, 0);
    assert_eq!(
        s.rows(0, 0, "SELECT 42 AS v, 'ok'"),
        vec![(42, "ok".into())]
    );
    assert_ne!(s.st(Op::Commit, 1, 1, None).0, 0);
    s.ok(Op::Rollback, 1, 1);

    s.sp(Op::Savepoint, 0, 1, "sp1");
    s.exec(0, 1, "INSERT INTO items VALUES (3, 'discarded')");
    s.sp(Op::RollbackToSavepoint, 0, 1, "sp1");
    s.ok(Op::Commit, 0, 1);
    assert_eq!(s.rows(0, 0, Q_ITEMS), vec![(1, "owner_kept".into())]);

    s.ok(Op::Begin, 1, 1);
    s.exec(1, 1, "INSERT INTO items VALUES (4, 'rolled_back')");
    s.ok(Op::Rollback, 1, 2);
    let (st, msg) = s.st(Op::Commit, 1, 1, None);
    assert_ne!(st, 0);
    assert!(msg.unwrap_or_default().contains("stale lease generation"));
    assert_eq!(s.rows(0, 0, Q_ITEMS), vec![(1, "owner_kept".into())]);
}

#[test]
fn sqlite_shared_cache_uri_broker_pins_dedicated_connections() {
    let s = SqliteSession::open("file:vtb_pin_shared?mode=memory&cache=shared", 4);
    s.exec(
        0,
        0,
        "CREATE TABLE sc_items (id INTEGER PRIMARY KEY, name TEXT)",
    );
    s.ok(Op::Begin, 0, 1);
    s.ok(Op::Begin, 1, 1);
    s.exec(0, 1, "INSERT INTO sc_items VALUES (1, 'shared_kept')");
    s.ok(Op::Commit, 0, 1);
    s.ok(Op::Rollback, 1, 1);
    assert_eq!(
        s.rows(0, 0, "SELECT id, name FROM sc_items ORDER BY id"),
        vec![(1, "shared_kept".into())]
    );
}

#[test]
fn sqlite_plain_memory_failed_deferred_fk_commit_rolls_back_cleanly() {
    let s = SqliteSession::open(":memory:", 2);
    s.exec(0, 0, "PRAGMA foreign_keys = ON");
    s.exec(0, 0, "CREATE TABLE parents (id INTEGER PRIMARY KEY)");
    let ddl = "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED)";
    s.exec(0, 0, ddl);
    s.ok(Op::Begin, 0, 1);
    s.exec(0, 1, "INSERT INTO children VALUES (1, 999)");

    let (st, msg) = s.st(Op::Commit, 0, 1, None);
    assert_ne!(st, 0, "deferred FK violation must fail on COMMIT");
    assert!(
        msg.unwrap_or_default()
            .to_ascii_lowercase()
            .contains("foreign key")
    );

    s.ok(Op::Begin, 1, 1);
    s.exec(1, 1, "INSERT INTO parents VALUES (10)");
    s.exec(1, 1, "INSERT INTO children VALUES (2, 10)");
    s.ok(Op::Commit, 1, 1);
}

#[test]
fn sqlite_begin_transaction_sql_variants_succeed() {
    let (s, _) = SqliteSession::open_wal(2);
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
        let lg = (idx as u64) + 1;
        assert_eq!(
            s.st(Op::Begin, 0, lg, Some(sql)),
            (0, None),
            "Begin `{sql}`"
        );
        s.ok(Op::Commit, 0, lg);
    }
}

#[test]
fn sqlite_same_gen_begin_vs_rollback_race_never_leaves_zombie_pin() {
    let (s, _) = SqliteSession::open_wal(4);
    for iter in 0u64..8 {
        let lg = iter + 1;
        let barrier = Barrier::new(2);
        let begin_st = std::thread::scope(|scope| {
            let (b1, s1) = (&barrier, &s);
            let h = scope.spawn(move || {
                b1.wait();
                s1.st(Op::Begin, 0, lg, None).0
            });
            let (b2, s2) = (&barrier, &s);
            scope.spawn(move || {
                b2.wait();
                s2.ok(Op::Rollback, 0, lg);
            });
            h.join().unwrap()
        });
        if begin_st != 0 {
            assert_ne!(s.st(Op::Commit, 0, lg, None).0, 0);
        } else {
            s.ok(Op::Rollback, 0, lg);
        }
    }
}

#[test]
fn sqlite_per_lease_cancel_isolates_pinned_slot_and_fences_stale_generation() {
    let (s, dsn) = SqliteSession::open_wal(4);
    s.exec(0, 0, "CREATE TABLE cancel_probe (v INTEGER)");
    assert_eq!(
        decode_response_status(&s.raw_req(Op::Begin, s.req(), 0, 2, Some("BEGIN DEFERRED"), None)),
        (0, None)
    );
    assert_eq!(
        decode_response_status(&s.raw_req(Op::Begin, s.req(), 1, 1, Some("BEGIN DEFERRED"), None)),
        (0, None)
    );

    let stale = decode_response(&s.raw_req(Op::Cancel, s.req(), 0, 1, None, None));
    assert_eq!(
        (stale.status, stale.err_class.as_deref()),
        (1, Some("OperationalError"))
    );
    assert!(
        stale
            .err_msg
            .as_deref()
            .unwrap_or("")
            .contains("stale lease generation")
    );

    let probe = rusqlite::Connection::open(&dsn).expect("open probe conn");
    probe
        .busy_timeout(Duration::ZERO)
        .expect("zero busy timeout");

    let done = AtomicBool::new(false);
    let slow_req = s.req();
    let wrong_req = s.req();
    let q_res = std::thread::scope(|scope| {
        let (s_ref, done_q) = (&s, &done);
        let h = scope.spawn(move || {
            let slow = Some(
                "INSERT INTO cancel_probe SELECT SUM(x) FROM (WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 100000000) SELECT x FROM cnt)",
            );
            let res = decode_response_status(&s_ref.raw_req(Op::Execute, slow_req, 0, 2, slow, None));
            done_q.store(true, Ordering::Release);
            res
        });
        // Wait until slow_req acquires the WAL write lock so it is registered and executing.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut entered = false;
        while std::time::Instant::now() < deadline && !done.load(Ordering::Acquire) {
            match probe.execute_batch("BEGIN IMMEDIATE") {
                Ok(()) => {
                    probe.execute_batch("ROLLBACK").expect("rollback probe");
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(rusqlite::Error::SqliteFailure(err, _))
                    if err.code == rusqlite::ErrorCode::DatabaseBusy =>
                {
                    entered = true;
                    break;
                }
                Err(err) => panic!("unexpected probe error: {err}"),
            }
        }
        assert!(entered, "slow_req did not enter SQLite execution in time");

        // Mismatched request_id and unleased generation=0 must not interrupt slow_req.
        s.ok_req(Op::Cancel, wrong_req, 0, 2);
        s.ok_req(Op::Cancel, slow_req, 0, 0);
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            !done.load(Ordering::Acquire),
            "mismatched request_id or generation=0 must not interrupt dedicated pinned query"
        );
        for _ in 0..100 {
            if done.load(Ordering::Acquire) {
                break;
            }
            s.ok_req(Op::Cancel, slow_req, 0, 2);
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            done.load(Ordering::Acquire),
            "timed out waiting for matching Cancel to interrupt slow_req"
        );
        h.join().unwrap()
    });
    drop(probe);
    assert_ne!(
        q_res.0, 0,
        "per-lease Cancel must interrupt dedicated pinned connection"
    );
    assert!(
        q_res
            .1
            .as_deref()
            .unwrap_or("")
            .to_ascii_lowercase()
            .contains("interrupt"),
        "expected interrupt error, got: {:?}",
        q_res.1
    );
    assert_eq!(
        s.rows(1, 1, "SELECT 42, 'sibling_ok'"),
        vec![(42, "sibling_ok".into())]
    );
    s.ok(Op::Commit, 1, 1);
    // SQLite auto-rolls back the enclosing transaction when sqlite3_interrupt stops an INSERT;
    // issuing Rollback releases the pinned slot on (0, 2).
    let rb = decode_response_status(&s.raw_req(Op::Rollback, s.req(), 0, 2, None, None));
    assert!(
        rb == (0, None) || rb.1.as_deref() == Some("cannot rollback - no transaction is active"),
        "unexpected rollback status after interrupted INSERT: {rb:?}"
    );
    s.ok(Op::Rollback, 0, 2);
    assert_eq!(
        s.rows(0, 0, "SELECT COUNT(*), 'empty' FROM cancel_probe"),
        vec![(0, "empty".into())]
    );
}
