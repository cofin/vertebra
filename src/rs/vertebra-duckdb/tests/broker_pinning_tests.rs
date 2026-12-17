use std::sync::Barrier;

use _duckdb::DuckDBBrokerBackend;
use tempfile::TempDir;
use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader, DbRpcOp};
use vertebra_db::BrokerPoolBackend;

fn mp_write_u64(buf: &mut Vec<u8>, v: u64) {
    if v <= 0x7f {
        buf.push(v as u8);
    } else if v <= u64::from(u8::MAX) {
        buf.push(0xcc);
        buf.push(v as u8);
    } else if v <= u64::from(u16::MAX) {
        buf.push(0xcd);
        buf.extend_from_slice(&(v as u16).to_be_bytes());
    } else if v <= u64::from(u32::MAX) {
        buf.push(0xce);
        buf.extend_from_slice(&(v as u32).to_be_bytes());
    } else {
        buf.push(0xcf);
        buf.extend_from_slice(&v.to_be_bytes());
    }
}

fn mp_write_opt_str(buf: &mut Vec<u8>, val: Option<&str>) {
    match val {
        None => buf.push(0xc0),
        Some(s) => {
            let b = s.as_bytes();
            if b.len() <= 31 {
                buf.push(0xa0 | (b.len() as u8));
            } else if b.len() <= usize::from(u8::MAX) {
                buf.push(0xd9);
                buf.push(b.len() as u8);
            } else {
                buf.push(0xda);
                buf.extend_from_slice(&(b.len() as u16).to_be_bytes());
            }
            buf.extend_from_slice(b);
        }
    }
}

fn encode_request_frame(
    op: DbRpcOp,
    request_id: u64,
    lease_slot: u32,
    lease_generation: u64,
    sql: Option<&str>,
    savepoint: Option<&str>,
) -> Vec<u8> {
    let mut out = DbRpcHeader::new(op, request_id, lease_slot, lease_generation)
        .encode()
        .to_vec();
    out.push(0x99);
    mp_write_u64(&mut out, u64::from(DBRPC_VERSION));
    mp_write_u64(&mut out, u64::from(op as u8));
    mp_write_u64(&mut out, request_id);
    mp_write_u64(&mut out, u64::from(lease_slot));
    mp_write_u64(&mut out, lease_generation);
    mp_write_opt_str(&mut out, sql);
    out.push(0x90);
    mp_write_opt_str(&mut out, savepoint);
    mp_write_u64(&mut out, 0);
    out
}

fn decode_mp_u64(src: &[u8], pos: &mut usize) -> u64 {
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0x00..=0x7f => u64::from(tag),
        0xcc => {
            let v = src[*pos];
            *pos += 1;
            u64::from(v)
        }
        0xcd => {
            let v = u16::from_be_bytes([src[*pos], src[*pos + 1]]);
            *pos += 2;
            u64::from(v)
        }
        0xce => {
            let v = u32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
            *pos += 4;
            u64::from(v)
        }
        0xcf => {
            let v = u64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
            *pos += 8;
            v
        }
        other => panic!("unexpected u64 msgpack tag 0x{other:02x}"),
    }
}

fn decode_mp_i64(src: &[u8], pos: &mut usize) -> i64 {
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0x00..=0x7f => i64::from(tag),
        0xe0..=0xff => i64::from(tag as i8),
        0xcc => {
            let v = src[*pos];
            *pos += 1;
            i64::from(v)
        }
        0xcd => {
            let v = u16::from_be_bytes([src[*pos], src[*pos + 1]]);
            *pos += 2;
            i64::from(v)
        }
        0xce => {
            let v = u32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
            *pos += 4;
            i64::from(v)
        }
        0xcf => {
            let v = u64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
            *pos += 8;
            i64::try_from(v).unwrap()
        }
        0xd0 => {
            let v = src[*pos] as i8;
            *pos += 1;
            i64::from(v)
        }
        0xd1 => {
            let v = i16::from_be_bytes([src[*pos], src[*pos + 1]]);
            *pos += 2;
            i64::from(v)
        }
        0xd2 => {
            let v = i32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
            *pos += 4;
            i64::from(v)
        }
        0xd3 => {
            let v = i64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
            *pos += 8;
            v
        }
        other => panic!("unexpected i64 msgpack tag 0x{other:02x}"),
    }
}

fn skip_mp_val(src: &[u8], pos: &mut usize) {
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => {}
        0x80..=0x8f => {
            for _ in 0..(tag & 0x0f) {
                skip_mp_val(src, pos);
                skip_mp_val(src, pos);
            }
        }
        0x90..=0x9f => {
            for _ in 0..(tag & 0x0f) {
                skip_mp_val(src, pos);
            }
        }
        0xa0..=0xbf => *pos += usize::from(tag & 0x1f),
        0xcc | 0xd0 => *pos += 1,
        0xcd | 0xd1 => *pos += 2,
        0xce | 0xd2 => *pos += 4,
        0xcf | 0xd3 => *pos += 8,
        0xd9 => {
            let len = usize::from(src[*pos]);
            *pos += 1 + len;
        }
        0xda => {
            let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
            *pos += 2 + len;
        }
        other => panic!("unexpected msgpack tag 0x{other:02x}"),
    }
}

fn decode_mp_opt_str(src: &[u8], pos: &mut usize) -> Option<String> {
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0xc0 => None,
        0xa0..=0xbf => {
            let len = usize::from(tag & 0x1f);
            let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
            *pos += len;
            Some(s)
        }
        0xd9 => {
            let len = usize::from(src[*pos]);
            *pos += 1;
            let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
            *pos += len;
            Some(s)
        }
        0xda => {
            let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
            *pos += 2;
            let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
            *pos += len;
            Some(s)
        }
        other => panic!("unexpected str msgpack tag 0x{other:02x}"),
    }
}

fn decode_response_status(frame: &[u8]) -> (u64, Option<String>) {
    assert_eq!(frame[0], 0x99);
    let mut pos = 1;
    let _req_id = decode_mp_u64(frame, &mut pos);
    let status = decode_mp_u64(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    let _err_cls = decode_mp_opt_str(frame, &mut pos);
    let err_msg = decode_mp_opt_str(frame, &mut pos);
    (status, err_msg)
}

fn decode_single_int_rows(frame: &[u8]) -> Vec<i64> {
    assert_eq!(frame[0], 0x99);
    let mut pos = 1;
    let _req_id = decode_mp_u64(frame, &mut pos);
    let status = decode_mp_u64(frame, &mut pos);
    assert_eq!(status, 0, "expected ok response");
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    let rows_tag = frame[pos];
    pos += 1;
    let row_count = match rows_tag {
        0x90..=0x9f => usize::from(rows_tag & 0x0f),
        other => panic!("expected compact rows array, got 0x{other:02x}"),
    };
    let mut out = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let row_tag = frame[pos];
        pos += 1;
        assert_eq!(row_tag, 0x91, "expected 1-column row");
        out.push(decode_mp_i64(frame, &mut pos));
    }
    out
}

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

fn run_lifecycle_isolation_and_fencing_suite(dsn: &str, file_path: Option<&str>) {
    let backend = DuckDBBrokerBackend::new();
    let pool_id = backend.open_pool(dsn, 4).expect("open pool");

    let create = backend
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
        .expect("create table");
    assert_eq!(decode_response_status(&create), (0, None));

    // 1. Begin with gen=0 fails cleanly; idle Rollback(None) succeeds; idle Commit/Savepoint/Rollback(sp) fail.
    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 2, 0, 0, None, None),
            )
            .is_err()
    );
    let idle_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 3, 0, 1, None, None),
        )
        .expect("idle rollback ok");
    assert_eq!(decode_response_status(&idle_rb), (0, None));

    for (req_id, op, sp, expected) in [
        (4, DbRpcOp::Commit, None, "cannot COMMIT: no transaction"),
        (
            5,
            DbRpcOp::Savepoint,
            Some("sp_idle"),
            "cannot SAVEPOINT: no transaction",
        ),
        (
            6,
            DbRpcOp::Rollback,
            Some("sp_idle"),
            "cannot ROLLBACK TO SAVEPOINT: no transaction",
        ),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, None, sp))
            .unwrap();
        let (status, msg) = decode_response_status(&resp);
        assert_ne!(status, 0);
        assert!(msg.unwrap_or_default().contains(expected));
    }

    // 2. Interleaved MVCC isolation across slot=0 (gen=1), slot=1 (gen=1), and unleased (0, 0),
    // plus Savepoint + Rollback(sp) replay on slot=0 without disturbing slot=1 or entry.inner.
    for (req_id, slot) in [(10, 0u32), (11, 1u32)] {
        let b = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, req_id, slot, 1, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&b), (0, None));
    }

    let ins1 = backend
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
        .unwrap();
    assert_eq!(decode_response_status(&ins1), (0, None));

    // Uncommitted INSERT on slot=0 is invisible to slot=1 and unleased (0, 0).
    assert_eq!(
        query_i64(&backend, pool_id, 1, 1, "SELECT COUNT(*) FROM items"),
        0
    );
    assert_eq!(
        query_i64(&backend, pool_id, 0, 0, "SELECT COUNT(*) FROM items"),
        0
    );

    let ins2 = backend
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
        .unwrap();
    assert_eq!(decode_response_status(&ins2), (0, None));
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 1, "SELECT id FROM items ORDER BY id"),
        vec![1]
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 1, 1, "SELECT id FROM items ORDER BY id"),
        vec![2]
    );

    // Savepoint + Rollback(sp) on slot=0 discards post-savepoint write without affecting slot=1.
    let sp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Savepoint, 14, 0, 1, None, Some("sp1")),
        )
        .unwrap();
    assert_eq!(decode_response_status(&sp), (0, None));
    let ins_tmp = backend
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
        .unwrap();
    assert_eq!(decode_response_status(&ins_tmp), (0, None));
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 1, "SELECT id FROM items ORDER BY id"),
        vec![1, 99]
    );
    let rb_sp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 16, 0, 1, None, Some("sp1")),
        )
        .unwrap();
    assert_eq!(decode_response_status(&rb_sp), (0, None));
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 1, "SELECT id FROM items ORDER BY id"),
        vec![1]
    );
    assert_eq!(
        query_col_i64(&backend, pool_id, 1, 1, "SELECT id FROM items ORDER BY id"),
        vec![2]
    );

    let c1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 17, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&c1), (0, None));
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 0, "SELECT id FROM items ORDER BY id"),
        vec![1]
    );
    // slot=1 continues under its snapshot until commit.
    assert_eq!(
        query_col_i64(&backend, pool_id, 1, 1, "SELECT id FROM items ORDER BY id"),
        vec![2]
    );
    let c2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 18, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&c2), (0, None));
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 0, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );

    // 3. Generation fencing on (slot=0, gen=2):
    let b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 20, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b2), (0, None));
    let ins_g2 = backend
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
        .unwrap();
    assert_eq!(decode_response_status(&ins_g2), (0, None));
    assert_eq!(
        query_i64(&backend, pool_id, 0, 0, "SELECT COUNT(*) FROM items"),
        2
    );

    // Unleased (0, 0) Rollback does not disturb active gen=2 tx.
    let unleased_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 22, 0, 0, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&unleased_rb), (0, None));

    // Stale gen=1 frames are rejected without mutating gen=2 tx.
    for (req_id, op, sql, sp) in [
        (23, DbRpcOp::Begin, None, None),
        (
            24,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (999)"),
            None,
        ),
        (25, DbRpcOp::Savepoint, None, Some("sp_stale")),
        (26, DbRpcOp::Commit, None, None),
        (27, DbRpcOp::Rollback, None, None),
    ] {
        let stale = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, sql, sp))
            .unwrap();
        let (status, msg) = decode_response_status(&stale);
        assert_ne!(status, 0);
        assert!(msg.unwrap_or_default().contains("stale lease generation"));
    }
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 2, "SELECT id FROM items ORDER BY id"),
        vec![1, 2, 100]
    );

    // Double Begin on (slot=0, gen=2) rolls back prior gen=2 write (100) cleanly.
    let double_b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 28, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&double_b2), (0, None));
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 2, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );
    let ins_g2b = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                29,
                0,
                2,
                Some("INSERT INTO items VALUES (200)"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&ins_g2b), (0, None));

    // Expired lease reclaim: Rollback(None) with bumped gen=3 >= pinned_gen=2 rolls back (200).
    let reclaim_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 30, 0, 3, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&reclaim_rb), (0, None));
    assert_eq!(
        query_col_i64(&backend, pool_id, 0, 0, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );

    // 4. Higher-gen Commit, Savepoint, Rollback(sp), and Execute evict stale pins and discard writes.
    for (base_req, stale_gen, newer_gen, op, sp, expected) in [
        (
            40,
            4u64,
            5u64,
            DbRpcOp::Commit,
            None,
            "cannot COMMIT: no transaction is in progress for lease generation",
        ),
        (
            50,
            6u64,
            7u64,
            DbRpcOp::Savepoint,
            Some("sp_newer"),
            "cannot SAVEPOINT: no transaction is in progress for lease generation",
        ),
        (
            60,
            8u64,
            9u64,
            DbRpcOp::Rollback,
            Some("sp_newer"),
            "cannot ROLLBACK TO SAVEPOINT: no transaction is in progress for lease generation",
        ),
    ] {
        let b = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, base_req, 0, stale_gen, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&b), (0, None));
        let ins = backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    base_req + 1,
                    0,
                    stale_gen,
                    Some("INSERT INTO items VALUES (300)"),
                    None,
                ),
            )
            .unwrap();
        assert_eq!(decode_response_status(&ins), (0, None));
        let newer = backend
            .execute(
                pool_id,
                &encode_request_frame(op, base_req + 2, 0, newer_gen, None, sp),
            )
            .unwrap();
        let (st, m) = decode_response_status(&newer);
        assert_ne!(st, 0);
        assert!(m.unwrap_or_default().contains(expected));
        assert_eq!(
            query_col_i64(&backend, pool_id, 0, 0, "SELECT id FROM items ORDER BY id"),
            vec![1, 2]
        );
        let stale_commit = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Commit, base_req + 3, 0, stale_gen, None, None),
            )
            .unwrap();
        let (sc_st, sc_msg) = decode_response_status(&stale_commit);
        assert_ne!(sc_st, 0);
        assert!(
            sc_msg
                .unwrap_or_default()
                .contains("stale lease generation")
        );
    }

    let b_evict = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 70, 0, 10, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_evict), (0, None));
    let ins_evict = backend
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
        .unwrap();
    assert_eq!(decode_response_status(&ins_evict), (0, None));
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

    // 5. close_pool drains and rolls back active pinned transactions.
    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 80, 0, 12, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_close), (0, None));
    let ins_close = backend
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
        .unwrap();
    assert_eq!(decode_response_status(&ins_close), (0, None));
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

    // max_size = 1 exercises clone_pinned_connection fallback when clone_seed is None.
    let single_pool = backend
        .open_pool(":memory:", 1)
        .expect("open max_size=1 pool");
    let init_single = backend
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
        .unwrap();
    assert_eq!(decode_response_status(&init_single), (0, None));
    let b0 = backend
        .execute(
            single_pool,
            &encode_request_frame(DbRpcOp::Begin, 101, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b0), (0, None));
    let b1 = backend
        .execute(
            single_pool,
            &encode_request_frame(DbRpcOp::Begin, 102, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b1), (0, None));
    let i0 = backend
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
        .unwrap();
    assert_eq!(decode_response_status(&i0), (0, None));
    assert_eq!(
        query_i64(&backend, single_pool, 1, 1, "SELECT COUNT(*) FROM t1"),
        0
    );
    let c0 = backend
        .execute(
            single_pool,
            &encode_request_frame(DbRpcOp::Commit, 104, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&c0), (0, None));
    let r1 = backend
        .execute(
            single_pool,
            &encode_request_frame(DbRpcOp::Rollback, 105, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&r1), (0, None));
    assert_eq!(
        query_col_i64(&backend, single_pool, 0, 0, "SELECT v FROM t1 ORDER BY v"),
        vec![10]
    );
    backend.close_pool(single_pool);

    // Concurrent multi-slot transactions and same-slot Begin generation race on max_size = 4.
    let pool_id = backend.open_pool(":memory:", 4).expect("open pool");
    let init_multi = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                200,
                0,
                0,
                Some("CREATE TABLE t2 (slot_id INT)"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&init_multi), (0, None));

    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        for slot in [1u32, 2u32] {
            let backend_ref = &backend;
            let barrier_ref = &barrier;
            scope.spawn(move || {
                let req_base = 210 + u64::from(slot) * 10;
                barrier_ref.wait();
                let b = backend_ref
                    .execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Begin, req_base, slot, 1, None, None),
                    )
                    .unwrap();
                assert_eq!(decode_response_status(&b), (0, None));
                barrier_ref.wait();
                let insert_sql = format!("INSERT INTO t2 VALUES ({slot})");
                let e = backend_ref
                    .execute(
                        pool_id,
                        &encode_request_frame(
                            DbRpcOp::Execute,
                            req_base + 1,
                            slot,
                            1,
                            Some(&insert_sql),
                            None,
                        ),
                    )
                    .unwrap();
                assert_eq!(decode_response_status(&e), (0, None));
                barrier_ref.wait();
                let c = backend_ref
                    .execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Commit, req_base + 2, slot, 1, None, None),
                    )
                    .unwrap();
                assert_eq!(decode_response_status(&c), (0, None));
            });
        }
    });
    assert_eq!(
        query_col_i64(
            &backend,
            pool_id,
            0,
            0,
            "SELECT slot_id FROM t2 ORDER BY slot_id"
        ),
        vec![1, 2]
    );

    let race_barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        let b1 = &race_barrier;
        let backend1 = &backend;
        scope.spawn(move || {
            b1.wait();
            let _ = backend1
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 300, 3, 10, None, None),
                )
                .unwrap();
        });
        let b2 = &race_barrier;
        let backend2 = &backend;
        scope.spawn(move || {
            b2.wait();
            let resp = backend2
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 301, 3, 11, None, None),
                )
                .unwrap();
            assert_eq!(decode_response_status(&resp), (0, None));
        });
    });
    let commit_gen10 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 302, 3, 10, None, None),
        )
        .unwrap();
    assert_ne!(decode_response_status(&commit_gen10).0, 0);
    let commit_gen11 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 303, 3, 11, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&commit_gen11), (0, None));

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

    // Stale generation Cancel on slot=0 (gen=1 < high_water_gen=2) must be rejected.
    let stale_cancel = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 3, 0, 1, None, None),
        )
        .unwrap();
    let (st, msg) = decode_response_status(&stale_cancel);
    assert_ne!(st, 0);
    assert!(msg.unwrap_or_default().contains("stale lease generation"));

    // Run a long-running query on slot=0 (gen=2) and interrupt ONLY slot=0 via per-lease Cancel.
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

    // Sibling slot=1 (gen=1) must remain unaffected and able to query and commit.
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
