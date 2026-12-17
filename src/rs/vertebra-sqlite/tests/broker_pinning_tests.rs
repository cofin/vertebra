use std::io::Cursor;
use std::sync::Barrier;

use _sqlite::SqliteBrokerBackend;
use arrow_array::{Int64Array, StringArray};
use arrow_ipc::reader::StreamReader;
use tempfile::NamedTempFile;
use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader, DbRpcOp};
use vertebra_db::BrokerPoolBackend;
use vertebra_db::arrow_shm::read_shm_arrow_frame;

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

struct DecodedResponse {
    status: u64,
    arrow_shm: Option<String>,
    err_msg: Option<String>,
}

fn decode_response(frame: &[u8]) -> DecodedResponse {
    assert_eq!(frame[0], 0x99);
    let mut pos = 1;
    let _req_id = decode_mp_u64(frame, &mut pos);
    let status = decode_mp_u64(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    let arrow_shm = decode_mp_opt_str(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    let _err_cls = decode_mp_opt_str(frame, &mut pos);
    let err_msg = decode_mp_opt_str(frame, &mut pos);
    DecodedResponse {
        status,
        arrow_shm,
        err_msg,
    }
}

fn decode_response_status(frame: &[u8]) -> (u64, Option<String>) {
    let resp = decode_response(frame);
    (resp.status, resp.err_msg)
}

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
    let ipc_bytes = read_shm_arrow_frame(&shm_name).expect("read SHM arrow frame");
    let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None).expect("arrow stream reader");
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
            rows.push((ids.value(i), names.value(i).to_string()));
        }
    }
    let rel = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::FetchChunk,
                req_id + 10_000,
                lease_slot,
                lease_generation,
                None,
                Some(&shm_name),
            ),
        )
        .expect("release shm");
    assert_eq!(decode_response_status(&rel), (0, None));
    rows
}

#[test]
fn sqlite_wal_broker_pinning_isolates_slots_savepoints_generations_and_close() {
    let tmp = NamedTempFile::new().expect("temp sqlite file");
    let dsn = tmp.path().to_str().expect("utf8 path").to_string();
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(&dsn, 4).expect("open WAL pool");

    let create = backend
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
        .expect("create table");
    assert_eq!(decode_response_status(&create), (0, None));

    // Idle Rollback(None) succeeds without error.
    let idle_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 2, 0, 1, None, None),
        )
        .expect("idle rollback");
    assert_eq!(decode_response_status(&idle_rb), (0, None));

    // Begin(None) on WAL defaults to BEGIN DEFERRED, so slot=0 writer + slot=1 reader + unleased (0,0) never hit SQLITE_BUSY.
    let b0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 3, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b0), (0, None));

    let ins0 = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                4,
                0,
                1,
                Some("INSERT INTO items VALUES (1, 'slot0_uncommitted')"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&ins0), (0, None));

    // Savepoint + discard + Rollback(sp1) + keep inside slot=0's uncommitted tx.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Savepoint, 5, 0, 1, None, Some("sp1")),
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
                        6,
                        0,
                        1,
                        Some("INSERT INTO items VALUES (99, 'discarded')"),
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
                    &encode_request_frame(DbRpcOp::Rollback, 7, 0, 1, None, Some("sp1")),
                )
                .unwrap()
        ),
        (0, None)
    );

    // Slot 0 sees its own uncommitted row; slot 1 (with open BEGIN DEFERRED) and unleased (0, 0) see empty table.
    let b1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 8, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b1), (0, None));

    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            9,
            0,
            1,
            "SELECT id, name FROM items ORDER BY id"
        ),
        vec![(1, "slot0_uncommitted".to_string())]
    );
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            10,
            1,
            1,
            "SELECT id, name FROM items ORDER BY id"
        ),
        Vec::<(i64, String)>::new()
    );
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            11,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id"
        ),
        Vec::<(i64, String)>::new()
    );

    // Unleased Rollback(None) on slot 0 must NOT roll back slot 0's active gen=1 transaction.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Rollback, 12, 0, 0, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    // Commit slot 0 and slot 1; now unleased (0, 0) sees committed row (1).
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 13, 0, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Commit, 14, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            15,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id"
        ),
        vec![(1, "slot0_uncommitted".to_string())]
    );

    // Generation fencing on slot=0, gen=2:
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 20, 0, 2, Some("BEGIN IMMEDIATE"), None),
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
                        Some("INSERT INTO items VALUES (2, 'gen2_rolled_back')"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );

    // Stale gen=1 ops must be rejected without mutating gen=2.
    for (req_id, op, sql, sp) in [
        (22, DbRpcOp::Begin, None, None),
        (
            23,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (3, 'stale')"),
            None,
        ),
        (24, DbRpcOp::Savepoint, None, Some("sp_stale")),
        (25, DbRpcOp::Commit, None, None),
        (26, DbRpcOp::Rollback, None, None),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, sql, sp))
            .unwrap();
        let (st, msg) = decode_response_status(&resp);
        assert_ne!(st, 0);
        assert!(msg.unwrap_or_default().contains("stale lease generation"));
    }

    // Bumped generation Rollback(None) (gen=3) evicts and rolls back gen=2.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Rollback, 27, 0, 3, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            28,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id"
        ),
        vec![(1, "slot0_uncommitted".to_string())]
    );

    // Higher-gen Execute evicts stale leftover pinned tx before running autocommit.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 29, 0, 4, Some("BEGIN EXCLUSIVE"), None),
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
                        30,
                        0,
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
                        31,
                        0,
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
            32,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id"
        ),
        vec![
            (1, "slot0_uncommitted".to_string()),
            (5, "gen5_autocommit".to_string()),
        ]
    );

    // Double Begin on same slot/gen rolls back prior uncommitted tx cleanly.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 33, 2, 1, None, None),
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
                        34,
                        2,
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
                    &encode_request_frame(DbRpcOp::Begin, 35, 2, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Commit, 36, 2, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        query_id_name_rows(
            &backend,
            pool_id,
            37,
            0,
            0,
            "SELECT id, name FROM items ORDER BY id"
        ),
        vec![
            (1, "slot0_uncommitted".to_string()),
            (5, "gen5_autocommit".to_string()),
        ]
    );

    // Open a pinned tx and verify close_pool drains and rolls back cleanly without leaks.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 38, 3, 1, None, None),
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
                        39,
                        3,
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

    // Reopen the same file and verify uncommitted row 7 was rolled back on close_pool.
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
        vec![
            (1, "slot0_uncommitted".to_string()),
            (5, "gen5_autocommit".to_string()),
        ]
    );
    backend.close_pool(reopened);
}

#[test]
fn sqlite_wal_broker_begin_fencing_idle_errors_and_concurrent_slots() {
    let tmp = NamedTempFile::new().expect("temp sqlite file");
    let dsn = tmp.path().to_str().expect("utf8 path").to_string();
    let backend = SqliteBrokerBackend::new();
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

    // Begin with gen=0 must fail cleanly.
    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 100, 0, 0, None, None),
            )
            .is_err()
    );

    // Idle Commit, Savepoint, and Rollback-to-savepoint fail with clear error messages.
    for (req_id, op, sp, expected) in [
        (101, DbRpcOp::Commit, None, "cannot COMMIT: no transaction"),
        (
            102,
            DbRpcOp::Savepoint,
            Some("sp_idle"),
            "cannot SAVEPOINT: no transaction",
        ),
        (
            103,
            DbRpcOp::Rollback,
            Some("sp_idle"),
            "cannot ROLLBACK TO SAVEPOINT: no transaction",
        ),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, None, sp))
            .unwrap();
        let (st, msg) = decode_response_status(&resp);
        assert_ne!(st, 0);
        assert!(msg.unwrap_or_default().contains(expected));
    }

    // Higher-gen Commit, Savepoint, and Rollback-to-savepoint evict stale active tx and report missing tx for newer gen.
    for (base_req, stale_gen, newer_gen, op, sp, expected) in [
        (
            110,
            6u64,
            7u64,
            DbRpcOp::Commit,
            None,
            "cannot COMMIT: no transaction is in progress for lease generation",
        ),
        (
            120,
            8u64,
            9u64,
            DbRpcOp::Savepoint,
            Some("sp_newer"),
            "cannot SAVEPOINT: no transaction is in progress for lease generation",
        ),
        (
            130,
            10u64,
            11u64,
            DbRpcOp::Rollback,
            Some("sp_newer"),
            "cannot ROLLBACK TO SAVEPOINT: no transaction is in progress for lease generation",
        ),
    ] {
        assert_eq!(
            decode_response_status(
                &backend
                    .execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Begin, base_req, 0, stale_gen, None, None),
                    )
                    .unwrap()
            ),
            (0, None)
        );
        let newer = backend
            .execute(
                pool_id,
                &encode_request_frame(op, base_req + 1, 0, newer_gen, None, sp),
            )
            .unwrap();
        let (st, msg) = decode_response_status(&newer);
        assert_ne!(st, 0);
        assert!(msg.unwrap_or_default().contains(expected));

        let stale_commit = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Commit, base_req + 2, 0, stale_gen, None, None),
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

    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        150,
                        0,
                        0,
                        Some("CREATE TABLE concurrent_t (id INTEGER PRIMARY KEY, name TEXT)"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );

    // Concurrent barrier-synchronized Begin+Select/Begin+Insert across slots without SQLITE_BUSY.
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        let b1 = &barrier;
        let be1 = &backend;
        scope.spawn(move || {
            b1.wait();
            assert_eq!(
                decode_response_status(
                    &be1.execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Begin, 200, 1, 1, None, None),
                    )
                    .unwrap()
                ),
                (0, None)
            );
            assert_eq!(
                decode_response_status(
                    &be1.execute(
                        pool_id,
                        &encode_request_frame(
                            DbRpcOp::Execute,
                            201,
                            1,
                            1,
                            Some("INSERT INTO concurrent_t VALUES (1, 'writer')"),
                            None,
                        ),
                    )
                    .unwrap()
                ),
                (0, None)
            );
            b1.wait();
            assert_eq!(
                decode_response_status(
                    &be1.execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Commit, 202, 1, 1, None, None),
                    )
                    .unwrap()
                ),
                (0, None)
            );
        });

        let b2 = &barrier;
        let be2 = &backend;
        scope.spawn(move || {
            b2.wait();
            assert_eq!(
                decode_response_status(
                    &be2.execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Begin, 210, 2, 1, None, None),
                    )
                    .unwrap()
                ),
                (0, None)
            );
            b2.wait();
            let rows = query_id_name_rows(
                be2,
                pool_id,
                211,
                2,
                1,
                "SELECT id, name FROM concurrent_t ORDER BY id",
            );
            assert!(rows.len() <= 1);
            assert_eq!(
                decode_response_status(
                    &be2.execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Rollback, 212, 2, 1, None, None),
                    )
                    .unwrap()
                ),
                (0, None)
            );
        });
    });

    // Barrier-synchronized same-slot Begin race between gen=10 and gen=11 always settles high-water gen=11.
    let race_barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        let b1 = &race_barrier;
        let be1 = &backend;
        scope.spawn(move || {
            b1.wait();
            let _ = be1
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 300, 3, 10, None, None),
                )
                .unwrap();
        });
        let b2 = &race_barrier;
        let be2 = &backend;
        scope.spawn(move || {
            b2.wait();
            let resp = be2
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 301, 3, 11, None, None),
                )
                .unwrap();
            assert_eq!(decode_response_status(&resp), (0, None));
        });
    });
    assert_ne!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 302, 3, 10, None, None),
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
                    &encode_request_frame(DbRpcOp::Commit, 303, 3, 11, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    backend.close_pool(pool_id);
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

    // Slot 0 begins gen=1 transaction and inserts with savepoint.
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

    // Slot 0 Savepoint -> Rollback(sp) -> Commit preserves only 'owner_kept'.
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
                    &encode_request_frame(DbRpcOp::Rollback, 11, 0, 1, None, Some("sp1")),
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

    // Now slot=1 can Begin on :memory: and be fenced by bumped-gen Rollback(gen=2).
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
                    &encode_request_frame(DbRpcOp::Begin, 3, 1, 1, None, None),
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

    let b1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 4, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b1), (0, None));

    let bad_ins = backend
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
        .unwrap();
    assert_eq!(decode_response_status(&bad_ins), (0, None));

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
    let b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 7, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b2), (0, None));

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

    let ok_commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 10, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&ok_commit), (0, None));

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

    // Sibling slot=1 (gen=1) must remain unaffected and able to query and commit.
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
