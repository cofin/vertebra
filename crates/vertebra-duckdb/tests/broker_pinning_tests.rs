use std::io::Cursor;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use _duckdb::DuckDBBrokerBackend;
use arrow_array::Int64Array;
use arrow_ipc::reader::StreamReader;
use tempfile::TempDir;
use vertebra_core::dbrpc::DbRpcOp as Op;
use vertebra_db::BrokerPoolBackend;
use vertebra_db::arrow_shm::read_shm_arrow_frame;
use vertebra_test_support::broker::{
    BrokerPinningFixture, DecodedResponse, decode_response, decode_response_status,
    decode_single_int_rows, encode_request_frame,
};
use vertebra_test_support::broker_pinning_suite;

struct DuckSession {
    _dir: Option<TempDir>,
    be: DuckDBBrokerBackend,
    pool: u64,
    next_req: AtomicU64,
}

impl DuckSession {
    fn open(dsn: &str, size: u32) -> Self {
        let be = DuckDBBrokerBackend::new();
        let pool = be.open_pool(dsn, size).expect("open duckdb pool");
        Self {
            _dir: None,
            be,
            pool,
            next_req: AtomicU64::new(1),
        }
    }
    fn open_file(size: u32) -> (Self, String) {
        let dir = TempDir::new().expect("tempdir");
        let dsn = dir
            .path()
            .join("broker.duckdb")
            .to_string_lossy()
            .into_owned();
        let be = DuckDBBrokerBackend::new();
        let pool = be.open_pool(&dsn, size).expect("open file pool");
        let s = Self {
            _dir: Some(dir),
            be,
            pool,
            next_req: AtomicU64::new(1),
        };
        (s, dsn)
    }
    fn raw(&self, op: Op, slot: u32, lg: u64, sql: Option<&str>, sp: Option<&str>) -> Vec<u8> {
        let req = self.next_req.fetch_add(1, Ordering::Relaxed);
        let f = encode_request_frame(op, req, slot, lg, sql, sp);
        self.be
            .execute(self.pool, &f)
            .expect("duckdb broker execute")
    }
    fn ok(&self, op: Op, slot: u32, lg: u64) {
        assert_eq!(
            decode_response_status(&self.raw(op, slot, lg, None, None)),
            (0, None)
        );
    }
    fn exec(&self, slot: u32, lg: u64, q: &str) {
        assert_eq!(
            decode_response_status(&self.raw(Op::Execute, slot, lg, Some(q), None)),
            (0, None)
        );
    }
    fn sp(&self, op: Op, slot: u32, lg: u64, name: &str) {
        assert_eq!(
            decode_response_status(&self.raw(op, slot, lg, None, Some(name))),
            (0, None)
        );
    }
    fn dec(
        &self,
        op: Op,
        slot: u32,
        lg: u64,
        sql: Option<&str>,
        sp: Option<&str>,
    ) -> DecodedResponse {
        decode_response(&self.raw(op, slot, lg, sql, sp))
    }
    fn col(&self, slot: u32, lg: u64, q: &str) -> Vec<i64> {
        decode_single_int_rows(&self.raw(Op::Execute, slot, lg, Some(q), None))
    }
    fn scalar(&self, slot: u32, lg: u64, q: &str) -> i64 {
        let rows = self.col(slot, lg, q);
        assert_eq!(rows.len(), 1);
        rows[0]
    }
}
impl Drop for DuckSession {
    fn drop(&mut self) {
        self.be.close_pool(self.pool);
    }
}

struct DuckMemFixture(DuckSession);
impl BrokerPinningFixture for DuckMemFixture {
    type Backend = DuckDBBrokerBackend;
    fn open() -> Self {
        Self(DuckSession::open(":memory:", 4))
    }
    fn backend(&self) -> &Self::Backend {
        &self.0.be
    }
    fn pool_id(&self) -> u64 {
        self.0.pool
    }
}

struct DuckFileFixture(DuckSession);
impl BrokerPinningFixture for DuckFileFixture {
    type Backend = DuckDBBrokerBackend;
    fn open() -> Self {
        Self(DuckSession::open_file(4).0)
    }
    fn backend(&self) -> &Self::Backend {
        &self.0.be
    }
    fn pool_id(&self) -> u64 {
        self.0.pool
    }
}

mod memory {
    use super::*;
    broker_pinning_suite!(fixture = DuckMemFixture);
}
mod file {
    use super::*;
    broker_pinning_suite!(fixture = DuckFileFixture);
}

#[test]
fn duckdb_broker_idle_errors_stale_fencing_and_journal_savepoints() {
    let s = DuckSession::open(":memory:", 4);
    for (op, sp) in [
        (Op::Commit, None),
        (Op::Savepoint, Some("sp_idle")),
        (Op::ReleaseSavepoint, Some("sp_idle")),
        (Op::RollbackToSavepoint, Some("sp_idle")),
    ] {
        let r = s.dec(op, 4, 1, None, sp);
        assert_eq!(
            (r.status, r.err_class.as_deref()),
            (1, Some("InterfaceError"))
        );
    }

    s.ok(Op::Begin, 4, 3);
    for (op, sql, sp) in [
        (Op::Begin, None, None),
        (Op::Execute, Some("SELECT 1"), None),
        (Op::Savepoint, None, Some("sp_stale")),
        (Op::ReleaseSavepoint, None, Some("sp_stale")),
        (Op::RollbackToSavepoint, None, Some("sp_stale")),
        (Op::Commit, None, None),
        (Op::Rollback, None, None),
        (Op::Cancel, None, None),
    ] {
        let st = s.dec(op, 4, 1, sql, sp);
        assert_eq!(
            (st.status, st.err_class.as_deref()),
            (1, Some("OperationalError"))
        );
    }
    s.ok(Op::Rollback, 4, 3);

    // Journal-replay savepoints discard rolled-back writes and keep committed ones.
    let q = "SELECT id FROM items ORDER BY id";
    s.exec(0, 0, "CREATE TABLE items (id BIGINT)");
    s.ok(Op::Begin, 1, 1);
    s.exec(1, 1, "INSERT INTO items VALUES (1)");
    s.sp(Op::Savepoint, 1, 1, "sp1");
    s.exec(1, 1, "INSERT INTO items VALUES (2)");
    s.sp(Op::RollbackToSavepoint, 1, 1, "sp1");
    s.sp(Op::ReleaseSavepoint, 1, 1, "sp1");
    s.exec(1, 1, "INSERT INTO items VALUES (3)");
    s.ok(Op::Commit, 1, 1);
    assert_eq!(s.col(0, 0, q), vec![1, 3]);

    // Unleased (0, 0) read does not see uncommitted writes from active pinned slot=2.
    s.ok(Op::Begin, 2, 1);
    s.exec(2, 1, "INSERT INTO items VALUES (99)");
    assert_eq!(s.col(0, 0, q), vec![1, 3]);
}

fn run_lifecycle_isolation_and_fencing_suite(dsn: &str, file_path: Option<&str>) {
    let s = DuckSession::open(dsn, 4);
    let q = "SELECT id FROM items ORDER BY id";
    let cnt = "SELECT COUNT(*) FROM items";

    s.exec(0, 0, "CREATE TABLE items (id INT)");
    s.ok(Op::Begin, 0, 1);
    s.ok(Op::Begin, 1, 1);
    s.exec(0, 1, "INSERT INTO items VALUES (1)");
    assert_eq!((s.scalar(1, 1, cnt), s.scalar(0, 0, cnt)), (0, 0));

    s.exec(1, 1, "INSERT INTO items VALUES (2)");
    assert_eq!((s.col(0, 1, q), s.col(1, 1, q)), (vec![1], vec![2]));

    s.sp(Op::Savepoint, 0, 1, "sp1");
    s.exec(0, 1, "INSERT INTO items VALUES (99)");
    s.sp(Op::RollbackToSavepoint, 0, 1, "sp1");
    assert_eq!((s.col(0, 1, q), s.col(1, 1, q)), (vec![1], vec![2]));

    s.ok(Op::Commit, 0, 1);
    assert_eq!((s.col(0, 0, q), s.col(1, 1, q)), (vec![1], vec![2]));
    s.ok(Op::Commit, 1, 1);
    assert_eq!(s.col(0, 0, q), vec![1, 2]);

    // Double Begin rolls back prior uncommitted write; bumped-gen Rollback reclaims pin.
    s.ok(Op::Begin, 0, 2);
    s.exec(0, 2, "INSERT INTO items VALUES (100)");
    s.ok(Op::Begin, 0, 2);
    assert_eq!(s.col(0, 2, q), vec![1, 2]);
    s.exec(0, 2, "INSERT INTO items VALUES (200)");
    s.ok(Op::Rollback, 0, 3);
    assert_eq!(s.col(0, 0, q), vec![1, 2]);

    // Higher-gen Execute evicts prior uncommitted pin; close_pool drains active tx.
    s.ok(Op::Begin, 0, 10);
    s.exec(0, 10, "INSERT INTO items VALUES (301)");
    assert_eq!(s.scalar(0, 11, cnt), 2);

    s.ok(Op::Begin, 0, 12);
    s.exec(0, 12, "INSERT INTO items VALUES (400)");
    drop(s);

    if let Some(path) = file_path {
        let sr = DuckSession::open(path, 2);
        assert_eq!(sr.col(0, 0, q), vec![1, 2]);
    }
}

#[test]
fn duckdb_broker_memory_isolation_savepoint_and_fencing() {
    run_lifecycle_isolation_and_fencing_suite(":memory:", None);
}

#[test]
fn duckdb_broker_file_isolation_savepoint_and_fencing() {
    let dir = TempDir::new().expect("tempdir");
    let dsn = dir
        .path()
        .join("pinned.duckdb")
        .to_string_lossy()
        .into_owned();
    run_lifecycle_isolation_and_fencing_suite(&dsn, Some(&dsn));
}

#[test]
fn duckdb_broker_single_writer_fallback() {
    let s = DuckSession::open(":memory:", 1);
    s.exec(0, 0, "CREATE TABLE t1 (v INT)");
    s.ok(Op::Begin, 0, 1);
    s.ok(Op::Begin, 1, 1);
    s.exec(0, 1, "INSERT INTO t1 VALUES (10)");
    assert_eq!(s.scalar(1, 1, "SELECT COUNT(*) FROM t1"), 0);
    s.ok(Op::Commit, 0, 1);
    s.ok(Op::Rollback, 1, 1);
    assert_eq!(s.col(0, 0, "SELECT v FROM t1 ORDER BY v"), vec![10]);
}

#[test]
fn duckdb_per_lease_cancel_isolates_pinned_slot_and_fences_stale_generation() {
    let s = DuckSession::open(":memory:", 4);
    s.ok(Op::Begin, 0, 2);
    s.ok(Op::Begin, 1, 1);

    let stale = s.dec(Op::Cancel, 0, 1, None, None);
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

    let done = AtomicBool::new(false);
    let q_res = std::thread::scope(|scope| {
        let (s_ref, done_q) = (&s, &done);
        let h = scope.spawn(move || {
            let slow = Some("SELECT COUNT(*) FROM range(10000000) a, range(200) b");
            let resp = s_ref.raw(Op::Execute, 0, 2, slow, None);
            done_q.store(true, Ordering::Release);
            decode_response_status(&resp)
        });
        for _ in 0..100 {
            if done.load(Ordering::Acquire) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
            s.ok(Op::Cancel, 0, 2);
        }
        h.join().unwrap()
    });
    assert_ne!(
        q_res.0, 0,
        "per-lease Cancel must interrupt target pinned DuckDB connection"
    );
    assert_eq!(s.scalar(1, 1, "SELECT 42"), 42);
    s.ok(Op::Commit, 1, 1);
    s.ok(Op::Rollback, 0, 2);
}

#[test]
fn duckdb_unpinned_cancel_does_not_cancel_active_pinned_transaction() {
    let s = DuckSession::open(":memory:", 4);
    s.ok(Op::Begin, 0, 1);

    let unpinned_done = AtomicBool::new(false);
    let (unpinned_res, pinned_res, leased_unpinned_res) = std::thread::scope(|scope| {
        let (s_ref, done_flag) = (&s, &unpinned_done);
        let h_unpinned = scope.spawn(move || {
            let slow = Some("SELECT COUNT(*) FROM range(10000000) a, range(200) b");
            let resp = s_ref.raw(Op::Execute, 0, 0, slow, None);
            done_flag.store(true, Ordering::Release);
            decode_response_status(&resp)
        });
        let h_pinned =
            scope.spawn(move || s_ref.col(0, 1, "SELECT SUM(i) FROM range(500000) t(i)"));
        let h_leased_unpinned =
            scope.spawn(move || s_ref.col(1, 1, "SELECT SUM(i) FROM range(500000) t(i)"));
        for _ in 0..100 {
            if unpinned_done.load(Ordering::Acquire) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
            s.ok(Op::Cancel, 0, 0);
        }
        (
            h_unpinned.join().unwrap(),
            h_pinned.join().unwrap(),
            h_leased_unpinned.join().unwrap(),
        )
    });
    assert_ne!(
        unpinned_res.0, 0,
        "gen=0 Cancel must interrupt unpinned query"
    );
    assert_eq!(pinned_res, vec![124_999_750_000]);
    assert_eq!(leased_unpinned_res, vec![124_999_750_000]);
    s.ok(Op::Commit, 0, 1);
}

#[test]
fn duckdb_large_result_arrow_spill_executes_statement_only_once() {
    let s = DuckSession::open(":memory:", 2);
    s.exec(0, 0, "CREATE SEQUENCE exec_once_seq START 1");
    let q = Some("SELECT nextval('exec_once_seq') AS v FROM range(300)");
    let resp = s.dec(Op::Execute, 0, 0, q, None);
    assert_eq!((resp.status, resp.err_msg.as_deref()), (0, None));
    let shm = resp
        .arrow_shm
        .expect("results > 256 rows must spill to Arrow SHM");
    let reader =
        StreamReader::try_new(Cursor::new(read_shm_arrow_frame(&shm).unwrap()), None).unwrap();
    let mut values = Vec::new();
    for batch in reader {
        let b = batch.expect("batch");
        let col = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64 col");
        values.extend((0..b.num_rows()).map(|idx| col.value(idx)));
    }
    assert_eq!(values, (1..=300).collect::<Vec<i64>>());
    assert_eq!(s.scalar(0, 0, "SELECT nextval('exec_once_seq')"), 301);
}
