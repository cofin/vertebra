use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use _postgres::PostgresBrokerBackend;
use tokio::io::AsyncReadExt;
use tokio::sync::Notify;
use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcOp};
use vertebra_db::BrokerPoolBackend;
use vertebra_test_support::broker::{
    BrokerContractOptions, BrokerPinningFixture, CancellableFixture, FaultInjectableFixture,
    decode_response, decode_response_status, decode_single_int_rows, encode_request_frame,
    encode_request_frame_with_chunk_rows,
};
use vertebra_test_support::broker_pinning_suite;
use vertebra_test_support::loopback::{LoopbackContext, LoopbackServer};
use vertebra_test_support::wire::pg::{
    frame_auth_ok, frame_backend_key_data, frame_command_complete, frame_data_row,
    frame_error_response, frame_parameter_status, frame_ready_for_query, frame_row_description,
    read_tagged_frontend_frame, write_frames,
};

fn frame_parse_complete() -> Vec<u8> {
    vec![b'1', 0, 0, 0, 4]
}

fn frame_bind_complete() -> Vec<u8> {
    vec![b'2', 0, 0, 0, 4]
}

fn frame_close_complete() -> Vec<u8> {
    vec![b'3', 0, 0, 0, 4]
}

fn frame_param_desc_empty() -> Vec<u8> {
    vec![b't', 0, 0, 0, 6, 0, 0]
}

fn frame_no_data() -> Vec<u8> {
    vec![b'n', 0, 0, 0, 4]
}

fn start_mock_pg_server() -> LoopbackServer {
    let cancel_waiters: Arc<Mutex<BTreeMap<i32, Arc<Notify>>>> =
        Arc::new(Mutex::new(BTreeMap::new()));

    LoopbackServer::start(move |mut stream, ctx: LoopbackContext| {
        let waiters = Arc::clone(&cancel_waiters);
        async move {
            loop {
                let mut len_buf = [0u8; 4];
                if stream.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let total_len = u32::from_be_bytes(len_buf) as usize;
                if !(8..=65_536).contains(&total_len) {
                    return;
                }
                let mut startup = vec![0u8; total_len - 4];
                if stream.read_exact(&mut startup).await.is_err() {
                    return;
                }
                let code = i32::from_be_bytes([startup[0], startup[1], startup[2], startup[3]]);
                if code == 80_877_103 {
                    if write_frames(&mut stream, &[vec![b'N']]).await.is_err() {
                        return;
                    }
                    continue;
                }
                if startup.len() >= 12 && code == 80_877_102 {
                    let pid = i32::from_be_bytes([startup[4], startup[5], startup[6], startup[7]]);
                    let secret =
                        i32::from_be_bytes([startup[8], startup[9], startup[10], startup[11]]);
                    ctx.events.push(pid as usize, format!("CANCEL:{secret}"));
                    if let Some(w) = waiters.lock().unwrap().get(&pid).cloned() {
                        w.notify_waiters();
                    }
                    return;
                }
                break;
            }

            let conn_id = ctx.conn_id;
            let conn_notify = Arc::new(Notify::new());
            waiters
                .lock()
                .unwrap()
                .insert(conn_id as i32, Arc::clone(&conn_notify));

            if write_frames(
                &mut stream,
                &[
                    frame_auth_ok(),
                    frame_parameter_status("server_version", "16.0"),
                    frame_backend_key_data(conn_id as i32, 99),
                    frame_ready_for_query(b'I'),
                ],
            )
            .await
            .is_err()
            {
                return;
            }

            let mut tx_status = b'I';
            let mut stmts: BTreeMap<String, String> = BTreeMap::new();
            let mut portals: BTreeMap<String, String> = BTreeMap::new();
            let mut queued: Vec<Vec<u8>> = Vec::new();
            let mut pending_sleep = false;
            let mut drop_conn = false;

            while let Ok((tag, payload)) = read_tagged_frontend_frame(&mut stream).await {
                match tag {
                    b'Q' => {
                        let sql = String::from_utf8_lossy(
                            payload.split(|b| *b == 0).next().unwrap_or(&[]),
                        )
                        .into_owned();
                        let upper = sql.trim().to_ascii_uppercase();
                        ctx.events.push(conn_id, format!("Q:{sql}"));
                        let cmd = if upper == "BEGIN" {
                            tx_status = b'T';
                            "BEGIN"
                        } else if upper == "COMMIT" {
                            let tag = if tx_status == b'E' {
                                "ROLLBACK"
                            } else {
                                "COMMIT"
                            };
                            tx_status = b'I';
                            tag
                        } else if upper.starts_with("ROLLBACK TO") {
                            "ROLLBACK"
                        } else if upper.starts_with("RELEASE SAVEPOINT") {
                            "RELEASE"
                        } else if upper == "ROLLBACK" {
                            tx_status = b'I';
                            "ROLLBACK"
                        } else if upper.starts_with("SAVEPOINT") {
                            "SAVEPOINT"
                        } else {
                            "SELECT 1"
                        };
                        if write_frames(
                            &mut stream,
                            &[
                                frame_command_complete(cmd),
                                frame_ready_for_query(tx_status),
                            ],
                        )
                        .await
                        .is_err()
                        {
                            break;
                        }
                    }
                    b'P' => {
                        let mut parts = payload.split(|b| *b == 0);
                        let name =
                            String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                        let sql = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                        stmts.insert(name, sql);
                        queued.push(frame_parse_complete());
                    }
                    b'D' => {
                        let is_stmt = payload.first().copied() == Some(b'S');
                        let target = String::from_utf8_lossy(
                            payload
                                .get(1..)
                                .unwrap_or(&[])
                                .split(|b| *b == 0)
                                .next()
                                .unwrap_or(&[]),
                        )
                        .into_owned();
                        let sql = if is_stmt {
                            stmts.get(&target).cloned().unwrap_or_default()
                        } else {
                            portals.get(&target).cloned().unwrap_or_default()
                        };
                        if is_stmt {
                            queued.push(frame_param_desc_empty());
                        }
                        if sql.contains("SELECT_FIVE")
                            || sql.contains("SELECT_FOUR")
                            || sql.contains("SELECT_ZERO")
                        {
                            queued.push(frame_row_description(&[("id", 20)]));
                        } else {
                            queued.push(frame_no_data());
                        }
                    }
                    b'B' => {
                        let mut parts = payload.split(|b| *b == 0);
                        let portal =
                            String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                        let stmt_name =
                            String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                        let sql = stmts.get(&stmt_name).cloned().unwrap_or_default();
                        portals.insert(portal, sql);
                        queued.push(frame_bind_complete());
                    }
                    b'E' => {
                        let portal = String::from_utf8_lossy(
                            payload.split(|b| *b == 0).next().unwrap_or(&[]),
                        )
                        .into_owned();
                        let sql = portals
                            .get(&portal)
                            .cloned()
                            .or_else(|| stmts.get(&portal).cloned())
                            .unwrap_or_else(|| "<unnamed>".to_string());
                        ctx.events.push(conn_id, format!("E:{sql}"));
                        if sql.contains("FAULT_DIRTY") {
                            drop_conn = true;
                        } else if sql.contains("ABORT_TX") {
                            if tx_status == b'T' {
                                tx_status = b'E';
                            }
                            queued.push(frame_error_response("22012", "division by zero", None));
                        } else if sql.contains("SLEEP_CANCEL") {
                            pending_sleep = true;
                        } else if sql.contains("SELECT_FIVE") {
                            for n in 1..=5 {
                                let s = n.to_string();
                                queued.push(frame_data_row(&[Some(s.as_bytes())]));
                            }
                            queued.push(frame_command_complete("SELECT 5"));
                        } else if sql.contains("SELECT_FOUR") {
                            for n in 10..=13 {
                                let s = n.to_string();
                                queued.push(frame_data_row(&[Some(s.as_bytes())]));
                            }
                            queued.push(frame_command_complete("SELECT 4"));
                        } else if sql.contains("SELECT_ZERO") {
                            queued.push(frame_command_complete("SELECT 0"));
                        } else {
                            queued.push(frame_command_complete("INSERT 0 1"));
                        }
                    }
                    b'C' => queued.push(frame_close_complete()),
                    b'S' => {
                        if drop_conn {
                            break;
                        }
                        if pending_sleep {
                            pending_sleep = false;
                            let release_notify = ctx.faults.blocked_notifier();
                            let cancelled = conn_notify.notified();
                            let released = release_notify.notified();
                            tokio::pin!(cancelled);
                            tokio::pin!(released);
                            cancelled.as_mut().enable();
                            released.as_mut().enable();
                            ctx.faults.mark_blocked_entered();
                            let was_cancelled = tokio::select! {
                            () = tokio::time::sleep(Duration::from_secs(10)) => panic!("broker query was neither cancelled nor released"),
                                () = &mut cancelled => true,
                                () = &mut released => false,
                            };
                            if was_cancelled {
                                queued.clear();
                                if tx_status == b'T' {
                                    tx_status = b'E';
                                }
                                queued.push(frame_error_response(
                                    "57014",
                                    "canceling statement due to user request",
                                    None,
                                ));
                            } else {
                                queued.push(frame_command_complete("SELECT 1"));
                            }
                        }
                        queued.push(frame_ready_for_query(tx_status));
                        let to_send = std::mem::take(&mut queued);
                        if write_frames(&mut stream, &to_send).await.is_err() {
                            break;
                        }
                    }
                    b'X' => break,
                    _ => {}
                }
            }
        }
    })
}

struct PgBrokerFixture {
    server: LoopbackServer,
    backend: PostgresBrokerBackend,
    pool_id: u64,
}

impl PgBrokerFixture {
    fn open_with_pool_size(pool_size: u32) -> Self {
        let server = start_mock_pg_server();
        let backend = PostgresBrokerBackend::new();
        let dsn = format!(
            "postgres://postgres@{}:{}/prod?sslmode=disable",
            server.addr().ip(),
            server.port()
        );
        let pool_id = backend.open_pool(&dsn, pool_size).expect("open pool");
        Self {
            server,
            backend,
            pool_id,
        }
    }
}

impl Drop for PgBrokerFixture {
    fn drop(&mut self) {
        self.backend.close_pool(self.pool_id);
    }
}

impl BrokerPinningFixture for PgBrokerFixture {
    type Backend = PostgresBrokerBackend;

    fn open() -> Self {
        Self::open_with_pool_size(4)
    }

    fn backend(&self) -> &Self::Backend {
        &self.backend
    }

    fn pool_id(&self) -> u64 {
        self.pool_id
    }

    fn options(&self) -> BrokerContractOptions {
        BrokerContractOptions::default()
    }
}

impl FaultInjectableFixture for PgBrokerFixture {
    fn trigger_dirty_error(&self, pool_id: u64, slot: u32, generation: u64) -> Vec<u8> {
        self.backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    401,
                    slot,
                    generation,
                    Some("SELECT /* FAULT_DIRTY */ 1"),
                    None,
                ),
            )
            .expect("dirty fault frame")
    }

    fn assert_dirty_conn_discarded(&self) {
        assert!(
            self.server.accepts() >= 2,
            "dirty connection must be discarded and replaced with a fresh backend socket"
        );
    }
}

impl CancellableFixture for PgBrokerFixture {
    fn slow_query_sql(&self) -> &'static str {
        "SELECT /* SLEEP_CANCEL */ 1"
    }

    fn wait_slow_queries_entered(&self, count: usize) {
        self.server
            .faults()
            .wait_blocked(count, Duration::from_secs(2));
    }

    fn release_slow_queries(&self) {
        self.server.faults().release_blocked();
    }

    fn assert_cancel_error(&self, response: &[u8]) {
        let outcome = decode_response(response);
        assert_eq!(outcome.status, 1);
        assert_eq!(outcome.err_class.as_deref(), Some("QueryCancelledError"));
        assert_eq!(outcome.sqlstate.as_deref(), Some("57014"));
    }

    fn assert_cancel_targeted_only_cancelled_slot(&self) {
        let cancel_count = self
            .server
            .events()
            .count_matching(|(_, ev)| ev.starts_with("CANCEL:"));
        assert_eq!(
            cancel_count, 1,
            "expected exactly one CancelRequest targeting only the cancelled slot"
        );
    }
}

broker_pinning_suite!(fixture = PgBrokerFixture, dirty_conn = true, cancel = true);

#[test]
fn postgres_broker_session_pinning_and_close_drain() {
    let fixture = PgBrokerFixture::open();
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();

    let ev_start = fixture.server.events().len();
    for (req_id, op, sql, sp) in [
        (101, DbRpcOp::Begin, None, None),
        (
            102,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (1)"),
            None,
        ),
        (103, DbRpcOp::Savepoint, None, Some("sp_pg")),
        (104, DbRpcOp::RollbackToSavepoint, None, Some("sp_pg")),
        (105, DbRpcOp::ReleaseSavepoint, None, Some("sp_pg")),
        (106, DbRpcOp::Commit, None, None),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 1, 1, sql, sp))
            .expect("pinned op");
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    let snapshot = fixture.server.events().snapshot();
    let slice = &snapshot[ev_start..];
    let find_cid = |label: &str| {
        slice
            .iter()
            .find(|(_, s)| s == label)
            .unwrap_or_else(|| panic!("{label} logged"))
            .0
    };
    let begin_cid = find_cid("Q:BEGIN");
    for label in [
        "E:INSERT INTO items VALUES (1)",
        "Q:SAVEPOINT sp_pg",
        "Q:ROLLBACK TO SAVEPOINT sp_pg",
        "Q:RELEASE SAVEPOINT sp_pg",
        "Q:COMMIT",
    ] {
        assert_eq!(find_cid(label), begin_cid);
    }

    let conc_ev_start = fixture.server.events().len();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for slot in [2u32, 3u32] {
            let barrier_ref = &barrier;
            scope.spawn(move || {
                let req_base = 200 + u64::from(slot) * 10;
                barrier_ref.wait();
                for (offset, op, sql) in [
                    (0, DbRpcOp::Begin, None),
                    (1, DbRpcOp::Execute, Some("SELECT 1")),
                    (2, DbRpcOp::Commit, None),
                ] {
                    if offset == 1 {
                        barrier_ref.wait();
                    }
                    let resp = backend
                        .execute(
                            pool_id,
                            &encode_request_frame(op, req_base + offset, slot, 1, sql, None),
                        )
                        .unwrap();
                    assert_eq!(decode_response_status(&resp), (0, None));
                }
            });
        }
    });

    let conc_snapshot = fixture.server.events().snapshot();
    let distinct_cids: BTreeMap<usize, usize> = conc_snapshot[conc_ev_start..]
        .iter()
        .filter(|(_, s)| s == "Q:BEGIN")
        .fold(BTreeMap::new(), |mut acc, (cid, _)| {
            *acc.entry(*cid).or_insert(0) += 1;
            acc
        });
    assert_eq!(
        distinct_cids.len(),
        2,
        "concurrent slots must pin distinct backend connections"
    );

    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 300, 1, 6, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_close).0, 0);
    let close_start = Instant::now();
    backend.close_pool(pool_id);
    assert!(
        close_start.elapsed() < Duration::from_secs(2),
        "close_pool must drain active pinned connections immediately"
    );
}

#[test]
fn postgres_broker_row_paging_pages_without_replaying_sql() {
    let fixture = PgBrokerFixture::open_with_pool_size(2);
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();

    let exec_chunk = |op, req_id, slot, generation, sql, chunk_rows| {
        backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    op, req_id, slot, generation, sql, None, None, chunk_rows,
                ),
            )
            .expect("chunked broker op")
    };

    // 1. Five distinct rows in pages 2, 2, 1 with a single server query.
    let ev_before = fixture.server.events().len();
    let p1_raw = exec_chunk(
        DbRpcOp::Execute,
        501,
        0,
        1,
        Some("SELECT /* SELECT_FIVE */ id"),
        2,
    );
    let p1 = decode_response(&p1_raw);
    assert_eq!(
        (p1.status, p1.version, p1.rowcount, p1.has_more),
        (0, DBRPC_VERSION, 2, true)
    );
    assert_eq!(decode_single_int_rows(&p1_raw), vec![1, 2]);

    let p2_raw = exec_chunk(DbRpcOp::FetchChunk, 501, 0, 1, None, 2);
    let p2 = decode_response(&p2_raw);
    assert_eq!((p2.status, p2.rowcount, p2.has_more), (0, 2, true));
    assert_eq!(decode_single_int_rows(&p2_raw), vec![3, 4]);

    let p3_raw = exec_chunk(DbRpcOp::FetchChunk, 501, 0, 1, None, 2);
    let p3 = decode_response(&p3_raw);
    assert_eq!((p3.status, p3.rowcount, p3.has_more), (0, 1, false));
    assert_eq!(decode_single_int_rows(&p3_raw), vec![5]);

    let exhausted = decode_response(&exec_chunk(DbRpcOp::FetchChunk, 501, 0, 1, None, 2));
    assert_eq!(exhausted.status, 1);
    assert_eq!(exhausted.err_class.as_deref(), Some("DataError"));

    let snapshot = fixture.server.events().snapshot();
    let exec_count = snapshot[ev_before..]
        .iter()
        .filter(|(_, s)| s.contains("SELECT_FIVE"))
        .count();
    assert_eq!(exec_count, 1, "paging must not replay SQL");

    // 2. Four distinct rows in exact pages 2, 2.
    let f1_raw = exec_chunk(
        DbRpcOp::Execute,
        502,
        0,
        1,
        Some("SELECT /* SELECT_FOUR */ id"),
        2,
    );
    let f1 = decode_response(&f1_raw);
    assert_eq!((f1.has_more, f1.rowcount), (true, 2));
    assert_eq!(decode_single_int_rows(&f1_raw), vec![10, 11]);

    let f2_raw = exec_chunk(DbRpcOp::FetchChunk, 502, 0, 1, None, 2);
    let f2 = decode_response(&f2_raw);
    assert_eq!((f2.has_more, f2.rowcount), (false, 2));
    assert_eq!(decode_single_int_rows(&f2_raw), vec![12, 13]);

    // 3. Zero-row result with chunk_rows > 0 returns immediately with has_more=false.
    let z_raw = exec_chunk(
        DbRpcOp::Execute,
        503,
        0,
        1,
        Some("SELECT /* SELECT_ZERO */ id"),
        2,
    );
    let z = decode_response(&z_raw);
    assert_eq!((z.status, z.rowcount, z.has_more), (0, 0, false));
    assert!(decode_single_int_rows(&z_raw).is_empty());

    // 4. chunk_rows=0 returns all 5 rows in a single frame.
    let all_raw = exec_chunk(
        DbRpcOp::Execute,
        504,
        0,
        1,
        Some("SELECT /* SELECT_FIVE */ id"),
        0,
    );
    let all = decode_response(&all_raw);
    assert_eq!((all.has_more, all.rowcount), (false, 5));
    assert_eq!(decode_single_int_rows(&all_raw), vec![1, 2, 3, 4, 5]);

    // 5. Independent cursors: closing cursor A does not disturb cursor B; cancel removes cursor B.
    let a1 = exec_chunk(
        DbRpcOp::Execute,
        601,
        0,
        1,
        Some("SELECT /* SELECT_FIVE */ id"),
        2,
    );
    assert!(decode_response(&a1).has_more);
    let b1 = exec_chunk(
        DbRpcOp::Execute,
        602,
        0,
        1,
        Some("SELECT /* SELECT_FOUR */ id"),
        2,
    );
    assert!(decode_response(&b1).has_more);

    let close_a = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Close, 601, 0, 1, None, None),
            )
            .expect("close cursor A"),
    );
    assert_eq!(close_a.status, 0);

    let fetch_a = decode_response(&exec_chunk(DbRpcOp::FetchChunk, 601, 0, 1, None, 2));
    assert_eq!(fetch_a.status, 1);
    assert_eq!(fetch_a.err_class.as_deref(), Some("DataError"));

    let cancel_b = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 602, 0, 1, None, None),
            )
            .expect("cancel cursor B"),
    );
    assert_eq!(cancel_b.status, 0);

    let fetch_b = decode_response(&exec_chunk(DbRpcOp::FetchChunk, 602, 0, 1, None, 2));
    assert_eq!(fetch_b.status, 1);
    assert_eq!(fetch_b.err_class.as_deref(), Some("DataError"));

    // 6. Unpinned paged cursor on a missing slot is retired when ROLLBACK(slot, g+1) arrives.
    let c_miss = decode_response(&exec_chunk(
        DbRpcOp::Execute,
        610,
        4,
        1,
        Some("SELECT /* SELECT_FIVE */ id"),
        2,
    ));
    assert_eq!((c_miss.status, c_miss.has_more), (0, true));
    assert_eq!(backend.active_cursor_count(), 1);

    let rb_missing = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 611, 4, 2, None, None),
            )
            .expect("rollback missing slot g+1"),
    );
    assert_eq!(rb_missing.status, 0);
    assert_eq!(
        backend.active_cursor_count(),
        0,
        "ROLLBACK(slot, g+1) on missing slot must retire unpinned paged cursors"
    );

    let fetch_retired_missing =
        decode_response(&exec_chunk(DbRpcOp::FetchChunk, 610, 4, 1, None, 2));
    assert_eq!(fetch_retired_missing.status, 1);
    assert_eq!(
        fetch_retired_missing.err_class.as_deref(),
        Some("OperationalError")
    );

    // 7. Unpinned paged cursor after a prior committed tx is retired by ROLLBACK(slot, g+1).
    for (req_id, op) in [(620, DbRpcOp::Begin), (621, DbRpcOp::Commit)] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 5, 1, None, None))
            .unwrap();
        assert_eq!(decode_response_status(&resp), (0, None));
    }
    let c_idle = decode_response(&exec_chunk(
        DbRpcOp::Execute,
        622,
        5,
        1,
        Some("SELECT /* SELECT_FIVE */ id"),
        2,
    ));
    assert_eq!((c_idle.status, c_idle.has_more), (0, true));
    assert_eq!(backend.active_cursor_count(), 1);

    let rb_idle = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 623, 5, 2, None, None),
            )
            .expect("rollback idle slot g+1"),
    );
    assert_eq!(rb_idle.status, 0);
    assert_eq!(
        backend.active_cursor_count(),
        0,
        "ROLLBACK(slot, g+1) on idle slot must retire unpinned paged cursors"
    );

    let fetch_retired_idle = decode_response(&exec_chunk(DbRpcOp::FetchChunk, 622, 5, 1, None, 2));
    assert_eq!(fetch_retired_idle.status, 1);
    assert_eq!(
        fetch_retired_idle.err_class.as_deref(),
        Some("OperationalError")
    );

    // 8. Unpinned paged cursor on a missing slot is retired by unpinned EXECUTE(slot, g+1).
    let c_exec = decode_response(&exec_chunk(
        DbRpcOp::Execute,
        630,
        6,
        1,
        Some("SELECT /* SELECT_FIVE */ id"),
        2,
    ));
    assert_eq!((c_exec.status, c_exec.has_more), (0, true));
    assert_eq!(backend.active_cursor_count(), 1);

    let exec_g2 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    631,
                    6,
                    2,
                    Some("SELECT /* SELECT_ZERO */ id"),
                    None,
                ),
            )
            .expect("unpinned execute g+1"),
    );
    assert_eq!(exec_g2.status, 0);
    assert_eq!(
        backend.active_cursor_count(),
        0,
        "EXECUTE(slot, g+1) on missing slot must retire unpinned paged cursors"
    );

    let fetch_retired_exec = decode_response(&exec_chunk(DbRpcOp::FetchChunk, 630, 6, 1, None, 2));
    assert_eq!(fetch_retired_exec.status, 1);
    assert_eq!(fetch_retired_exec.err_class.as_deref(), Some("DataError"));
}

#[test]
fn postgres_broker_rejects_commit_on_aborted_tx_and_restores_dialect_name() {
    use vertebra_db::BrokerEngineBackend;

    let fixture = PgBrokerFixture::open_with_pool_size(2);
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();
    assert_eq!(backend.dialect_name(), "postgresql");

    let begin = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 700, 0, 1, None, None),
            )
            .expect("begin"),
    );
    assert_eq!(begin.status, 0);

    let bad = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    701,
                    0,
                    1,
                    Some("SELECT /* ABORT_TX */ 1"),
                    None,
                ),
            )
            .expect("abort tx"),
    );
    assert_eq!(bad.status, 1);

    let commit = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Commit, 702, 0, 1, None, None),
            )
            .expect("commit on aborted tx"),
    );
    assert_eq!(commit.status, 1, "COMMIT on aborted 'E' tx must fail");
    assert_eq!(commit.err_class.as_deref(), Some("OperationalError"));
    assert!(
        commit
            .err_msg
            .as_deref()
            .unwrap_or_default()
            .contains("ROLLBACK"),
        "unexpected commit error: {:?}",
        commit.err_msg
    );
}
