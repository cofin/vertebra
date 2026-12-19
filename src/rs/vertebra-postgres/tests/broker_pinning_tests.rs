mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use _postgres::PostgresBrokerBackend;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcOp};
use vertebra_db::BrokerPoolBackend;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, assert_broker_tx_pinning_contract, assert_broker_v2_wire_contract,
    decode_response, decode_response_status, decode_single_int_rows, encode_request_frame,
    encode_request_frame_with_chunk_rows,
};

use support::{
    frame_auth_ok, frame_backend_key_data, frame_parameter_status, frame_ready_for_query,
    read_tagged_frontend_frame, write_frames,
};

fn frame_command_complete(tag: &str) -> Vec<u8> {
    let mut payload = tag.as_bytes().to_vec();
    payload.push(0);
    let len = (4 + payload.len() as u32).to_be_bytes();
    let mut out = vec![b'C'];
    out.extend_from_slice(&len);
    out.extend_from_slice(&payload);
    out
}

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

fn frame_row_description_int8(col_name: &str) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&1u16.to_be_bytes());
    payload.extend_from_slice(col_name.as_bytes());
    payload.push(0);
    payload.extend_from_slice(&0u32.to_be_bytes()); // table oid
    payload.extend_from_slice(&0u16.to_be_bytes()); // col attr
    payload.extend_from_slice(&20u32.to_be_bytes()); // int8 oid
    payload.extend_from_slice(&8i16.to_be_bytes()); // typlen
    payload.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
    payload.extend_from_slice(&0u16.to_be_bytes()); // text format
    let len = (4 + payload.len() as u32).to_be_bytes();
    let mut out = vec![b'T'];
    out.extend_from_slice(&len);
    out.extend_from_slice(&payload);
    out
}

fn frame_data_row_text(val: &str) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&1u16.to_be_bytes());
    let b = val.as_bytes();
    payload.extend_from_slice(&(b.len() as i32).to_be_bytes());
    payload.extend_from_slice(b);
    let len = (4 + payload.len() as u32).to_be_bytes();
    let mut out = vec![b'D'];
    out.extend_from_slice(&len);
    out.extend_from_slice(&payload);
    out
}

fn frame_error_response(code: &str, msg: &str) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.push(b'S');
    payload.extend_from_slice(b"ERROR\0");
    payload.push(b'C');
    payload.extend_from_slice(code.as_bytes());
    payload.push(0);
    payload.push(b'M');
    payload.extend_from_slice(msg.as_bytes());
    payload.push(0);
    payload.push(0);
    let len = (4 + payload.len() as u32).to_be_bytes();
    let mut out = vec![b'E'];
    out.extend_from_slice(&len);
    out.extend_from_slice(&payload);
    out
}

struct MockPgServer {
    addr: SocketAddr,
    events: Arc<Mutex<Vec<(usize, String)>>>,
    sleep_entered: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    thread_handle: Option<thread::JoinHandle<()>>,
}

impl MockPgServer {
    fn start() -> Self {
        let events = Arc::new(Mutex::new(Vec::new()));
        let sleep_entered = Arc::new(AtomicUsize::new(0));
        let cancel_waiters: Arc<Mutex<BTreeMap<i32, Arc<Notify>>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let (tx, rx) = std::sync::mpsc::channel();

        let events_srv = Arc::clone(&events);
        let sleep_entered_srv = Arc::clone(&sleep_entered);
        let cancel_waiters_srv = Arc::clone(&cancel_waiters);
        let stop_srv = Arc::clone(&stop);
        let notify_srv = Arc::new(Notify::new());
        let notify_stop = Arc::clone(&notify);
        let _ = &notify_srv;

        let thread_handle = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            rt.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
                let addr = listener.local_addr().expect("addr");
                tx.send(addr).expect("send addr");
                let next_conn_id = Arc::new(AtomicUsize::new(1));
                let mut tasks = Vec::new();
                while !stop_srv.load(Ordering::Acquire) {
                    tokio::select! {
                        accept_res = listener.accept() => {
                            let Ok((mut stream, _)) = accept_res else { break; };
                            let _ = stream.set_nodelay(true);
                            let log = Arc::clone(&events_srv);
                            let sleep_cnt = Arc::clone(&sleep_entered_srv);
                            let waiters = Arc::clone(&cancel_waiters_srv);
                            let next_id = Arc::clone(&next_conn_id);
                            tasks.push(tokio::spawn(async move {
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
                                    let code = i32::from_be_bytes([
                                        startup[0], startup[1], startup[2], startup[3],
                                    ]);
                                    if code == 80_877_103 {
                                        if write_frames(&mut stream, &[vec![b'N']]).await.is_err() {
                                            return;
                                        }
                                        continue;
                                    }
                                    if startup.len() >= 12 && code == 80_877_102 {
                                        let pid = i32::from_be_bytes([
                                            startup[4], startup[5], startup[6], startup[7],
                                        ]);
                                        let secret = i32::from_be_bytes([
                                            startup[8], startup[9], startup[10], startup[11],
                                        ]);
                                        log.lock()
                                            .unwrap()
                                            .push((pid as usize, format!("CANCEL:{secret}")));
                                        if let Some(w) = waiters.lock().unwrap().get(&pid).cloned() {
                                            w.notify_waiters();
                                        }
                                        return;
                                    }
                                    break;
                                }
                                let conn_id = next_id.fetch_add(1, Ordering::Relaxed);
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
                                ).await.is_err() {
                                    return;
                                }
                                let mut tx_status = b'I';
                                let mut stmts: BTreeMap<String, String> = BTreeMap::new();
                                let mut portals: BTreeMap<String, String> = BTreeMap::new();
                                let mut queued: Vec<Vec<u8>> = Vec::new();
                                let mut pending_sleep = false;
                                while let Ok((tag, payload)) = read_tagged_frontend_frame(&mut stream).await {
                                    match tag {
                                        b'Q' => {
                                            let sql = String::from_utf8_lossy(payload.split(|b| *b == 0).next().unwrap_or(&[])).into_owned();
                                            let upper = sql.trim().to_ascii_uppercase();
                                            log.lock().unwrap().push((conn_id, format!("Q:{sql}")));
                                            let cmd = if upper == "BEGIN" {
                                                tx_status = b'T';
                                                "BEGIN"
                                            } else if upper == "COMMIT" {
                                                tx_status = b'I';
                                                "COMMIT"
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
                                            if write_frames(&mut stream, &[frame_command_complete(cmd), frame_ready_for_query(tx_status)]).await.is_err() {
                                                break;
                                            }
                                        }
                                        b'P' => {
                                            let mut parts = payload.split(|b| *b == 0);
                                            let name = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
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
                                                queued.push(frame_row_description_int8("id"));
                                            } else {
                                                queued.push(frame_no_data());
                                            }
                                        }
                                        b'B' => {
                                            let mut parts = payload.split(|b| *b == 0);
                                            let portal = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                                            let stmt_name = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                                            let sql = stmts.get(&stmt_name).cloned().unwrap_or_default();
                                            portals.insert(portal, sql);
                                            queued.push(frame_bind_complete());
                                        }
                                        b'E' => {
                                            let portal = String::from_utf8_lossy(payload.split(|b| *b == 0).next().unwrap_or(&[])).into_owned();
                                            let sql = portals
                                                .get(&portal)
                                                .cloned()
                                                .or_else(|| stmts.get(&portal).cloned())
                                                .unwrap_or_else(|| "<unnamed>".to_string());
                                            log.lock().unwrap().push((conn_id, format!("E:{sql}")));
                                            if sql.contains("SLEEP_CANCEL") {
                                                pending_sleep = true;
                                            } else if sql.contains("SELECT_FIVE") {
                                                for n in 1..=5 {
                                                    queued.push(frame_data_row_text(&n.to_string()));
                                                }
                                                queued.push(frame_command_complete("SELECT 5"));
                                            } else if sql.contains("SELECT_FOUR") {
                                                for n in 10..=13 {
                                                    queued.push(frame_data_row_text(&n.to_string()));
                                                }
                                                queued.push(frame_command_complete("SELECT 4"));
                                            } else if sql.contains("SELECT_ZERO") {
                                                queued.push(frame_command_complete("SELECT 0"));
                                            } else {
                                                queued.push(frame_command_complete("INSERT 0 1"));
                                            }
                                        }
                                        b'C' => {
                                            queued.push(frame_close_complete());
                                        }
                                        b'S' => {
                                            if pending_sleep {
                                                pending_sleep = false;
                                                let notified = conn_notify.notified();
                                                tokio::pin!(notified);
                                                sleep_cnt.fetch_add(1, Ordering::Release);
                                                notified.await;
                                                queued.clear();
                                                if tx_status == b'T' {
                                                    tx_status = b'E';
                                                }
                                                queued.push(frame_error_response(
                                                    "57014",
                                                    "canceling statement due to user request",
                                                ));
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
                            }));
                        }
                        _ = notify_stop.notified() => break,
                    }
                }
                for t in tasks {
                    t.abort();
                }
            });
        });
        let addr = rx.recv().expect("server addr");
        Self {
            addr,
            events,
            sleep_entered,
            stop,
            notify,
            thread_handle: Some(thread_handle),
        }
    }
}

impl Drop for MockPgServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.notify.notify_waiters();
        if let Some(h) = self.thread_handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn postgres_broker_v2_wire_and_tx_pinning_contract() {
    let srv = MockPgServer::start();
    let backend = PostgresBrokerBackend::new();
    let dsn = format!(
        "postgres://postgres@{}:{}/prod?sslmode=disable",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");
    let opts = BrokerContractOptions::default();

    assert_broker_v2_wire_contract(&backend, pool_id, &opts);
    assert_broker_tx_pinning_contract(&backend, pool_id, &opts);

    // Verify server-side session pinning across BEGIN -> EXECUTE -> SAVEPOINT -> ROLLBACK_TO_SAVEPOINT -> RELEASE_SAVEPOINT -> COMMIT.
    let ev_start = srv.events.lock().unwrap().len();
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
    {
        let ev = srv.events.lock().unwrap();
        let slice = &ev[ev_start..];
        let begin_ev = slice
            .iter()
            .find(|(_, s)| s == "Q:BEGIN")
            .expect("BEGIN logged");
        let exec_ev = slice
            .iter()
            .find(|(_, s)| s == "E:INSERT INTO items VALUES (1)")
            .expect("Execute logged");
        let sp_ev = slice
            .iter()
            .find(|(_, s)| s == "Q:SAVEPOINT sp_pg")
            .expect("SAVEPOINT logged");
        let rb_ev = slice
            .iter()
            .find(|(_, s)| s == "Q:ROLLBACK TO SAVEPOINT sp_pg")
            .expect("ROLLBACK TO SAVEPOINT logged");
        let rel_ev = slice
            .iter()
            .find(|(_, s)| s == "Q:RELEASE SAVEPOINT sp_pg")
            .expect("RELEASE SAVEPOINT logged");
        let commit_ev = slice
            .iter()
            .find(|(_, s)| s == "Q:COMMIT")
            .expect("COMMIT logged");
        assert_eq!(exec_ev.0, begin_ev.0);
        assert_eq!(sp_ev.0, begin_ev.0);
        assert_eq!(rb_ev.0, begin_ev.0);
        assert_eq!(rel_ev.0, begin_ev.0);
        assert_eq!(commit_ev.0, begin_ev.0);
    }

    // Barrier-synchronized concurrent transactions on distinct lease slots use distinct backend connections.
    let conc_ev_start = srv.events.lock().unwrap().len();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for slot in [2u32, 3u32] {
            let backend_ref = &backend;
            let barrier_ref = &barrier;
            scope.spawn(move || {
                let req_base = 200 + u64::from(slot) * 10;
                barrier_ref.wait();
                let b = backend_ref
                    .execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Begin, req_base, slot, 1, None, None),
                    )
                    .unwrap();
                assert_eq!(decode_response_status(&b), (0, None));
                barrier_ref.wait();
                let e = backend_ref
                    .execute(
                        pool_id,
                        &encode_request_frame(
                            DbRpcOp::Execute,
                            req_base + 1,
                            slot,
                            1,
                            Some("SELECT 1"),
                            None,
                        ),
                    )
                    .unwrap();
                assert_eq!(decode_response_status(&e), (0, None));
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
    {
        let ev = srv.events.lock().unwrap();
        let distinct_cids: BTreeMap<usize, usize> = ev[conc_ev_start..]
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
    }

    // close_pool drains active pinned transaction without stalling.
    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 300, 1, 6, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_close).0, 0);
    let close_start = std::time::Instant::now();
    backend.close_pool(pool_id);
    assert!(
        close_start.elapsed() < std::time::Duration::from_secs(2),
        "close_pool must drain active pinned connections immediately"
    );
}

#[test]
fn postgres_broker_row_paging_pages_without_replaying_sql() {
    let srv = MockPgServer::start();
    let backend = PostgresBrokerBackend::new();
    let dsn = format!(
        "postgres://postgres@{}:{}/prod?sslmode=disable",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 2).expect("open pool");

    // 1. Five distinct rows in pages 2, 2, 1 with a single server query.
    let ev_before = srv.events.lock().unwrap().len();
    let p1_raw = backend
        .execute(
            pool_id,
            &encode_request_frame_with_chunk_rows(
                DbRpcOp::Execute,
                501,
                0,
                1,
                Some("SELECT /* SELECT_FIVE */ id"),
                None,
                None,
                2,
            ),
        )
        .expect("page 1");
    let p1 = decode_response(&p1_raw);
    assert_eq!(p1.status, 0);
    assert_eq!(p1.version, DBRPC_VERSION);
    assert_eq!(p1.rowcount, 2);
    assert!(p1.has_more);
    assert_eq!(decode_single_int_rows(&p1_raw), vec![1, 2]);

    let p2_raw = backend
        .execute(
            pool_id,
            &encode_request_frame_with_chunk_rows(
                DbRpcOp::FetchChunk,
                501,
                0,
                1,
                None,
                None,
                None,
                2,
            ),
        )
        .expect("page 2");
    let p2 = decode_response(&p2_raw);
    assert_eq!(p2.status, 0);
    assert_eq!(p2.rowcount, 2);
    assert!(p2.has_more);
    assert_eq!(decode_single_int_rows(&p2_raw), vec![3, 4]);

    let p3_raw = backend
        .execute(
            pool_id,
            &encode_request_frame_with_chunk_rows(
                DbRpcOp::FetchChunk,
                501,
                0,
                1,
                None,
                None,
                None,
                2,
            ),
        )
        .expect("page 3");
    let p3 = decode_response(&p3_raw);
    assert_eq!(p3.status, 0);
    assert_eq!(p3.rowcount, 1);
    assert!(!p3.has_more);
    assert_eq!(decode_single_int_rows(&p3_raw), vec![5]);

    // Exhausted cursor rejects subsequent FETCH_CHUNK with DataError.
    let exhausted = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    501,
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

    {
        let ev = srv.events.lock().unwrap();
        let exec_count = ev[ev_before..]
            .iter()
            .filter(|(_, s)| s.contains("SELECT_FIVE"))
            .count();
        assert_eq!(exec_count, 1, "paging must not replay SQL");
    }

    // 2. Four distinct rows in exact pages 2, 2.
    let f1_raw = backend
        .execute(
            pool_id,
            &encode_request_frame_with_chunk_rows(
                DbRpcOp::Execute,
                502,
                0,
                1,
                Some("SELECT /* SELECT_FOUR */ id"),
                None,
                None,
                2,
            ),
        )
        .expect("four page 1");
    let f1 = decode_response(&f1_raw);
    assert!(f1.has_more);
    assert_eq!(f1.rowcount, 2);
    assert_eq!(decode_single_int_rows(&f1_raw), vec![10, 11]);

    let f2_raw = backend
        .execute(
            pool_id,
            &encode_request_frame_with_chunk_rows(
                DbRpcOp::FetchChunk,
                502,
                0,
                1,
                None,
                None,
                None,
                2,
            ),
        )
        .expect("four page 2");
    let f2 = decode_response(&f2_raw);
    assert!(!f2.has_more);
    assert_eq!(f2.rowcount, 2);
    assert_eq!(decode_single_int_rows(&f2_raw), vec![12, 13]);

    // 3. Zero-row result with chunk_rows > 0 returns immediately with has_more=false.
    let z_raw = backend
        .execute(
            pool_id,
            &encode_request_frame_with_chunk_rows(
                DbRpcOp::Execute,
                503,
                0,
                1,
                Some("SELECT /* SELECT_ZERO */ id"),
                None,
                None,
                2,
            ),
        )
        .expect("zero rows");
    let z = decode_response(&z_raw);
    assert_eq!(z.status, 0);
    assert_eq!(z.rowcount, 0);
    assert!(!z.has_more);
    assert!(decode_single_int_rows(&z_raw).is_empty());

    // 4. chunk_rows=0 returns all 5 rows in a single frame.
    let all_raw = backend
        .execute(
            pool_id,
            &encode_request_frame_with_chunk_rows(
                DbRpcOp::Execute,
                504,
                0,
                1,
                Some("SELECT /* SELECT_FIVE */ id"),
                None,
                None,
                0,
            ),
        )
        .expect("single frame");
    let all = decode_response(&all_raw);
    assert!(!all.has_more);
    assert_eq!(all.rowcount, 5);
    assert_eq!(decode_single_int_rows(&all_raw), vec![1, 2, 3, 4, 5]);

    // 5. Independent cursors: closing cursor A does not disturb cursor B; cancel removes cursor B.
    let a1 = backend
        .execute(
            pool_id,
            &encode_request_frame_with_chunk_rows(
                DbRpcOp::Execute,
                601,
                0,
                1,
                Some("SELECT /* SELECT_FIVE */ id"),
                None,
                None,
                2,
            ),
        )
        .expect("cursor A");
    assert!(decode_response(&a1).has_more);
    let b1 = backend
        .execute(
            pool_id,
            &encode_request_frame_with_chunk_rows(
                DbRpcOp::Execute,
                602,
                0,
                1,
                Some("SELECT /* SELECT_FOUR */ id"),
                None,
                None,
                2,
            ),
        )
        .expect("cursor B");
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

    let fetch_a = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    601,
                    0,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("fetch closed cursor A"),
    );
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

    let fetch_b = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    602,
                    0,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("fetch cancelled cursor B"),
    );
    assert_eq!(fetch_b.status, 1);
    assert_eq!(fetch_b.err_class.as_deref(), Some("DataError"));

    // 6. Unpinned paged cursor on a missing slot is retired when ROLLBACK(slot, g+1) arrives.
    let c_miss = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    610,
                    4,
                    1,
                    Some("SELECT /* SELECT_FIVE */ id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("unpinned cursor on missing slot"),
    );
    assert_eq!(c_miss.status, 0);
    assert!(c_miss.has_more);
    assert_eq!(backend.active_cursor_count(), 1);

    let rb_missing_advance = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 611, 4, 2, None, None),
            )
            .expect("rollback missing slot g+1"),
    );
    assert_eq!(rb_missing_advance.status, 0);
    assert_eq!(
        backend.active_cursor_count(),
        0,
        "ROLLBACK(slot, g+1) on missing slot must retire unpinned paged cursors"
    );

    let fetch_retired_missing = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    610,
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
    assert_eq!(fetch_retired_missing.status, 1);
    assert_eq!(
        fetch_retired_missing.err_class.as_deref(),
        Some("OperationalError")
    );

    // 7. Unpinned paged cursor created after a prior committed tx (state.entry.is_none()) is
    //    retired when ROLLBACK(slot, g+1) arrives.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 620, 5, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Commit, 621, 5, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    let c_idle = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    622,
                    5,
                    1,
                    Some("SELECT /* SELECT_FIVE */ id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("unpinned cursor after commit"),
    );
    assert_eq!(c_idle.status, 0);
    assert!(c_idle.has_more);
    assert_eq!(backend.active_cursor_count(), 1);

    let rb_idle_advance = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 623, 5, 2, None, None),
            )
            .expect("rollback idle slot g+1"),
    );
    assert_eq!(rb_idle_advance.status, 0);
    assert_eq!(
        backend.active_cursor_count(),
        0,
        "ROLLBACK(slot, g+1) on idle slot must retire unpinned paged cursors"
    );

    let fetch_retired_idle = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    622,
                    5,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("fetch retired idle cursor"),
    );
    assert_eq!(fetch_retired_idle.status, 1);
    assert_eq!(
        fetch_retired_idle.err_class.as_deref(),
        Some("OperationalError")
    );

    // 8. Unpinned paged cursor on a missing slot is also retired when unpinned EXECUTE(slot, g+1) arrives.
    let c_exec = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::Execute,
                    630,
                    6,
                    1,
                    Some("SELECT /* SELECT_FIVE */ id"),
                    None,
                    None,
                    2,
                ),
            )
            .expect("unpinned cursor before higher-gen execute"),
    );
    assert_eq!(c_exec.status, 0);
    assert!(c_exec.has_more);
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

    let fetch_retired_exec = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame_with_chunk_rows(
                    DbRpcOp::FetchChunk,
                    630,
                    6,
                    1,
                    None,
                    None,
                    None,
                    2,
                ),
            )
            .expect("fetch cursor retired by unpinned execute g+1"),
    );
    assert_eq!(fetch_retired_exec.status, 1);
    assert_eq!(fetch_retired_exec.err_class.as_deref(), Some("DataError"));

    backend.close_pool(pool_id);
}

#[test]
fn postgres_broker_cancel_supports_pinned_generation_fencing_and_unpinned_isolation() {
    use std::time::Duration;

    let srv = MockPgServer::start();
    let backend = PostgresBrokerBackend::new();
    let dsn = format!(
        "postgres://postgres@127.0.0.1:{}/testdb?sslmode=disable",
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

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

    let pinned_outcome = std::thread::scope(|scope| {
        let be = &backend;
        let handle = scope.spawn(move || {
            let resp = be
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        4,
                        0,
                        2,
                        Some("SELECT /* SLEEP_CANCEL */ 1"),
                        None,
                    ),
                )
                .unwrap();
            decode_response(&resp)
        });

        for _ in 0..200 {
            if srv.sleep_entered.load(Ordering::Acquire) >= 1 {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(srv.sleep_entered.load(Ordering::Acquire), 1);

        let cancel_ok = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 5, 0, 2, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&cancel_ok), (0, None));

        handle.join().unwrap()
    });
    assert_eq!(pinned_outcome.status, 1);
    assert_eq!(
        pinned_outcome.err_class.as_deref(),
        Some("QueryCancelledError")
    );
    assert_eq!(pinned_outcome.sqlstate.as_deref(), Some("57014"));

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
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 7, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    backend.close_pool(pool_id);
}
