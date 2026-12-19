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
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_db::dbrpc_test_codec::{decode_response_status, encode_request_frame};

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
                                            if payload.first().copied() == Some(b'S') {
                                                queued.push(frame_param_desc_empty());
                                            }
                                            queued.push(frame_no_data());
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
fn postgres_broker_backend_pins_generations_handles_idle_rollback_and_drains_on_close() {
    let srv = MockPgServer::start();
    let backend = PostgresBrokerBackend::new();
    let dsn = format!(
        "postgres://postgres@{}:{}/prod?sslmode=disable",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 2).expect("open pool");

    // 1. Idle Rollback(None) without an active pinned tx succeeds cleanly without pool rollback failure.
    let idle_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 1, 0, 1, None, None),
        )
        .expect("idle rollback ok");
    assert_eq!(decode_response_status(&idle_rb).0, 0);

    // 2. Full pinned lifecycle on (slot=0, gen=1): Begin -> Execute -> Savepoint -> Rollback(sp) -> Commit.
    for (req_id, op, sql, sp) in [
        (2, DbRpcOp::Begin, None, None),
        (
            3,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (1)"),
            None,
        ),
        (4, DbRpcOp::Savepoint, None, Some("sp1")),
        (5, DbRpcOp::Rollback, None, Some("sp1")),
        (6, DbRpcOp::Commit, None, None),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, sql, sp))
            .expect("pinned op");
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    let pin_conn_id = {
        let ev = srv.events.lock().unwrap();
        let begin_ev = ev
            .iter()
            .find(|(_, s)| s == "Q:BEGIN")
            .expect("BEGIN logged");
        let exec_ev = ev
            .iter()
            .find(|(_, s)| s == "E:INSERT INTO items VALUES (1)")
            .expect("Execute logged");
        let commit_ev = ev
            .iter()
            .find(|(_, s)| s == "Q:COMMIT")
            .expect("COMMIT logged");
        assert_eq!(exec_ev.0, begin_ev.0);
        assert_eq!(commit_ev.0, begin_ev.0);
        begin_ev.0
    };
    assert!(pin_conn_id >= 1);

    // 3. Generation fencing on (slot=0, gen=2):
    // Unleased (0, 0) Execute must NOT run inside slot 0's active tx;
    // Stale gen=1 Execute/Savepoint/Commit/Rollback must be rejected without mutating gen=2 tx;
    // Double Begin cleans up cleanly; BrokerHost bumped gen=3 Rollback rolls back gen=2 tx.
    let b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 10, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b2).0, 0);

    let unleased = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 11, 0, 0, Some("SELECT 42"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&unleased).0, 0);

    for (req_id, op, sql, sp) in [
        (
            12,
            DbRpcOp::Execute,
            Some("INSERT INTO bad VALUES (1)"),
            None,
        ),
        (13, DbRpcOp::Savepoint, None, Some("sp_stale")),
        (14, DbRpcOp::Commit, None, None),
        (15, DbRpcOp::Rollback, None, None),
    ] {
        let stale = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, sql, sp))
            .unwrap();
        let (status, msg) = decode_response_status(&stale);
        assert_ne!(status, 0);
        assert!(msg.unwrap_or_default().contains("stale lease generation"));
    }

    // Re-begin on same slot/gen rolls back prior pinned tx cleanly.
    let double_b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 16, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&double_b2).0, 0);

    // BrokerHost crash recovery uses bumped generation (gen=3 >= pinned_gen=2).
    let reclaim_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 17, 0, 3, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&reclaim_rb), (0, None));

    // Verify unleased (0, 0) ran on a separate pooled connection while gen=2 held its pinned transaction.
    {
        let ev = srv.events.lock().unwrap();
        let begin_positions: Vec<(usize, usize)> = ev
            .iter()
            .enumerate()
            .filter(|(_, (_, s))| s == "Q:BEGIN")
            .map(|(idx, (cid, _))| (idx, *cid))
            .collect();
        let (unleased_idx, unleased_cid) = ev
            .iter()
            .enumerate()
            .find(|(_, (_, s))| s == "E:SELECT 42")
            .map(|(idx, (cid, _))| (idx, *cid))
            .expect("unleased SELECT 42 logged");
        assert!(begin_positions.len() >= 3);
        let (gen2_begin_idx, gen2_begin_cid) = begin_positions[1];
        let (double_begin_idx, _) = begin_positions[2];
        assert!(gen2_begin_idx < unleased_idx && unleased_idx < double_begin_idx);
        assert_ne!(unleased_cid, gen2_begin_cid);
        assert!(!ev.iter().any(|(_, s)| s == "E:INSERT INTO bad VALUES (1)"));
    }

    // 4. Higher generation Execute evicts stale leftover pinned connection before running autocommit.
    let b_stale = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 18, 0, 4, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_stale).0, 0);
    let evicted = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 19, 0, 5, Some("SELECT 99"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&evicted).0, 0);

    // 5. close_pool drains active pinned transaction without stalling 5s.
    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 20, 0, 6, None, None),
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
fn postgres_broker_begin_fencing_idle_errors_and_concurrent_slots() {
    let srv = MockPgServer::start();
    let backend = PostgresBrokerBackend::new();
    let dsn = format!(
        "postgres://postgres@{}:{}/prod?sslmode=disable",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

    // Begin with gen=0 must be rejected cleanly before acquiring any connection.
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
        let (status, msg) = decode_response_status(&resp);
        assert_ne!(status, 0);
        assert!(msg.unwrap_or_default().contains(expected));
    }

    // Active gen=5 transaction on slot 0 rejects stale Begin(gen=2) and unleased Rollback(gen=0), keeping gen=5 live.
    let b5 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 104, 0, 5, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b5), (0, None));

    let stale_begin = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 105, 0, 2, None, None),
        )
        .unwrap();
    let (status, msg) = decode_response_status(&stale_begin);
    assert_ne!(status, 0);
    assert!(msg.unwrap_or_default().contains("stale lease generation"));

    let unleased_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 106, 0, 0, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&unleased_rb), (0, None));

    let c5 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 107, 0, 5, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&c5), (0, None));

    // Higher-gen Commit, Savepoint, and Rollback-to-savepoint evict stale transaction and return specific error.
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
        let b = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, base_req, 0, stale_gen, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&b), (0, None));
        let ev_before = srv.events.lock().unwrap().len();
        let newer = backend
            .execute(
                pool_id,
                &encode_request_frame(op, base_req + 1, 0, newer_gen, None, sp),
            )
            .unwrap();
        let (st, m) = decode_response_status(&newer);
        assert_ne!(st, 0);
        assert!(m.unwrap_or_default().contains(expected));
        {
            let ev = srv.events.lock().unwrap();
            assert!(
                ev[ev_before..].iter().any(|(_, s)| s == "Q:ROLLBACK"),
                "expected server-side ROLLBACK during eviction of gen={stale_gen} by {op:?}(gen={newer_gen})"
            );
        }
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
                .contains("stale lease generation"),
            "evicted stale gen must remain rejected after newer gen"
        );
        let newer_idle_commit = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Commit, base_req + 3, 0, newer_gen, None, None),
            )
            .unwrap();
        let (nc_st, nc_msg) = decode_response_status(&newer_idle_commit);
        assert_ne!(nc_st, 0);
        assert!(
            nc_msg
                .unwrap_or_default()
                .contains("cannot COMMIT: no transaction")
        );
    }

    // Barrier-synchronized concurrent transactions on distinct lease slots use distinct backend connections.
    let conc_ev_start = srv.events.lock().unwrap().len();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for slot in [1u32, 2u32] {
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

    // Barrier-synchronized same-slot Begin race between gen=10 and gen=11 always settles high-water gen=11.
    let race_barrier = std::sync::Barrier::new(2);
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
fn postgres_rollback_on_missing_slot_records_high_water_gen_fencing_delayed_begin() {
    let srv = MockPgServer::start();
    let backend = PostgresBrokerBackend::new();
    let dsn = format!(
        "postgres://postgres@127.0.0.1:{}/testdb?sslmode=disable",
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 2).expect("open pool");

    let rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 1, 6, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&rb), (0, None));

    let stale_begin = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 2, 6, 1, None, None),
        )
        .unwrap();
    let (st, msg) = decode_response_status(&stale_begin);
    assert_ne!(st, 0);
    assert!(msg.unwrap_or_default().contains("stale lease generation"));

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

    // Pin slot=0 (gen=2) and slot=1 (gen=1).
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

    // Stale generation Cancel on slot=0 (gen=1 < 2) must be rejected without sending CancelRequest.
    let stale_cancel = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 3, 0, 1, None, None),
        )
        .unwrap();
    let (sc_st, sc_msg) = decode_response_status(&stale_cancel);
    assert_ne!(sc_st, 0);
    assert!(
        sc_msg
            .unwrap_or_default()
            .contains("stale lease generation")
    );
    assert!(
        !srv.events
            .lock()
            .unwrap()
            .iter()
            .any(|(_, ev)| ev.starts_with("CANCEL:")),
        "stale Cancel must not transmit CancelRequest"
    );

    // Cancel an in-flight pinned query on slot=0 (gen=2) while slot=1 stays unaffected.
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
            decode_response_status(&resp)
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
    assert_ne!(
        pinned_outcome.0, 0,
        "pinned Cancel must cancel slot=0's in-flight query"
    );
    assert!(
        pinned_outcome
            .1
            .unwrap_or_default()
            .contains("canceling statement")
    );

    // Roll back aborted slot=0 tx; sibling slot=1 remains healthy and commits.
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

    // Now pin slot=2 (gen=1) and run an unpinned (gen=0) blocking query; Cancel(gen=0) must cancel
    // ONLY the unpinned query and leave pinned slot=2 completely untouched.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 10, 2, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    let cancel_count_before = srv
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, e)| e.starts_with("CANCEL:"))
        .count();

    let unpinned_outcome = std::thread::scope(|scope| {
        let be = &backend;
        let handle = scope.spawn(move || {
            let resp = be
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        11,
                        0,
                        0,
                        Some("SELECT /* SLEEP_CANCEL */ 2"),
                        None,
                    ),
                )
                .unwrap();
            decode_response_status(&resp)
        });

        for _ in 0..200 {
            if srv.sleep_entered.load(Ordering::Acquire) >= 2 {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(srv.sleep_entered.load(Ordering::Acquire), 2);

        let cancel_unpinned = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 12, 0, 0, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&cancel_unpinned), (0, None));

        handle.join().unwrap()
    });
    assert_ne!(
        unpinned_outcome.0, 0,
        "gen=0 Cancel must cancel the unpinned query"
    );
    let cancel_count_after = srv
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, e)| e.starts_with("CANCEL:"))
        .count();
    assert_eq!(
        cancel_count_after - cancel_count_before,
        1,
        "gen=0 Cancel must send CancelRequest only for the unpinned query, not pinned slot=2"
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 13, 2, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    backend.close_pool(pool_id);
}
