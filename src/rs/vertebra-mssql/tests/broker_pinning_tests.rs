use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use _mssql::broker::MssqlBrokerBackend;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, assert_broker_concurrent_slot_pinning_and_begin_race,
    assert_broker_higher_gen_eviction_contract, assert_broker_tx_pinning_contract,
    assert_broker_v2_wire_contract, decode_response, decode_response_status, encode_request_frame,
};

const PKT_SQL_BATCH: u8 = 0x01;
const PKT_RPC: u8 = 0x03;
const PKT_TABULAR_RESULT: u8 = 0x04;
const PKT_ATTENTION: u8 = 0x06;
const PKT_TRANS_MGR: u8 = 0x0E;
const PKT_LOGIN7: u8 = 0x10;
const PKT_PRELOGIN: u8 = 0x12;

fn wrap_tds_packet(pkt_type: u8, payload: &[u8]) -> Vec<u8> {
    let total_len = (8 + payload.len()) as u16;
    let mut out = Vec::with_capacity(total_len as usize);
    out.push(pkt_type);
    out.push(0x01);
    out.extend_from_slice(&total_len.to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    out.push(1);
    out.push(0);
    out.extend_from_slice(payload);
    out
}

async fn read_tds_message(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut full_payload = Vec::new();
    let mut msg_type;
    loop {
        let mut hdr = [0u8; 8];
        stream.read_exact(&mut hdr).await?;
        msg_type = hdr[0];
        let status = hdr[1];
        let total_len = u16::from_be_bytes([hdr[2], hdr[3]]) as usize;
        let body_len = total_len.saturating_sub(8);
        let mut chunk = vec![0u8; body_len];
        if body_len > 0 {
            stream.read_exact(&mut chunk).await?;
        }
        full_payload.extend_from_slice(&chunk);
        if (status & 0x01) != 0 {
            break;
        }
    }
    Ok((msg_type, full_payload))
}

fn build_prelogin_response_not_supported() -> Vec<u8> {
    let body = vec![
        0x00, 0x00, 0x10, 0x00, 0x06, 0x01, 0x00, 0x16, 0x00, 0x01, 0x02, 0x00, 0x17, 0x00, 0x01,
        0xFF, 16, 0, 0x03, 0xE8, 0, 0, 0x02, 0x00,
    ];
    wrap_tds_packet(PKT_TABULAR_RESULT, &body)
}

fn put_b_varchar(buf: &mut Vec<u8>, s: &str) {
    let units: Vec<u16> = s.encode_utf16().collect();
    buf.push(units.len() as u8);
    for u in units {
        buf.extend_from_slice(&u.to_le_bytes());
    }
}

fn append_loginack_token(buf: &mut Vec<u8>) {
    let mut ack = Vec::new();
    ack.push(1);
    ack.extend_from_slice(&0x7400_0004u32.to_be_bytes());
    put_b_varchar(&mut ack, "Microsoft SQL Server");
    ack.extend_from_slice(&0x1000_03E8u32.to_le_bytes());

    buf.push(0xAD);
    buf.extend_from_slice(&(ack.len() as u16).to_le_bytes());
    buf.extend_from_slice(&ack);
}

fn append_done_token(buf: &mut Vec<u8>, token_byte: u8, status: u16, cur_cmd: u16, rows: u64) {
    buf.push(token_byte);
    buf.extend_from_slice(&status.to_le_bytes());
    buf.extend_from_slice(&cur_cmd.to_le_bytes());
    buf.extend_from_slice(&rows.to_le_bytes());
}

fn append_single_int_resultset(buf: &mut Vec<u8>, value: i32) {
    buf.push(0x81);
    buf.extend_from_slice(&1u16.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0x0008u16.to_le_bytes());
    buf.push(0x38);
    put_b_varchar(buf, "val");

    buf.push(0xD1);
    buf.extend_from_slice(&value.to_le_bytes());
}

fn decode_utf16le_ascii_lossy(payload: &[u8]) -> String {
    let mut out = String::new();
    for &pair in payload.as_chunks::<2>().0 {
        let u = u16::from_le_bytes(pair);
        if (0x20..=0x7E).contains(&u) {
            out.push(char::from_u32(u as u32).unwrap_or(' '));
        }
    }
    out
}

fn decode_utf16le_search_text(payload: &[u8]) -> String {
    let even = decode_utf16le_ascii_lossy(payload);
    if payload.len() > 1 {
        let odd = decode_utf16le_ascii_lossy(&payload[1..]);
        format!("{even}\n{odd}")
    } else {
        even
    }
}

struct MockMssqlServer {
    addr: SocketAddr,
    events: Arc<Mutex<Vec<(usize, String)>>>,
    slow_entered: Arc<AtomicUsize>,
    release_slow: Arc<Notify>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    thread_handle: Option<thread::JoinHandle<()>>,
}

impl MockMssqlServer {
    fn start() -> Self {
        let events = Arc::new(Mutex::new(Vec::new()));
        let slow_entered = Arc::new(AtomicUsize::new(0));
        let release_slow = Arc::new(Notify::new());
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let (tx, rx) = std::sync::mpsc::channel();

        let events_srv = Arc::clone(&events);
        let slow_entered_srv = Arc::clone(&slow_entered);
        let release_slow_srv = Arc::clone(&release_slow);
        let stop_srv = Arc::clone(&stop);
        let notify_srv = Arc::clone(&notify);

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
                            let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                            let events_conn = Arc::clone(&events_srv);
                            let slow_entered_conn = Arc::clone(&slow_entered_srv);
                            let release_slow_conn = Arc::clone(&release_slow_srv);
                            let stop_conn = Arc::clone(&stop_srv);
                            tasks.push(tokio::spawn(async move {
                                let Ok((pkt_ty, _)) = read_tds_message(&mut stream).await else {
                                    return;
                                };
                                if pkt_ty != PKT_PRELOGIN {
                                    return;
                                }
                                if stream.write_all(&build_prelogin_response_not_supported()).await.is_err() {
                                    return;
                                }
                                let Ok((pkt_ty, _)) = read_tds_message(&mut stream).await else {
                                    return;
                                };
                                if pkt_ty != PKT_LOGIN7 {
                                    return;
                                }
                                let mut login_resp = Vec::new();
                                append_loginack_token(&mut login_resp);
                                append_done_token(&mut login_resp, 0xFD, 0, 0, 0);
                                if stream
                                    .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &login_resp))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }

                                while !stop_conn.load(Ordering::Acquire) {
                                    let Ok((cmd_ty, payload)) = read_tds_message(&mut stream).await else {
                                        break;
                                    };
                                    match cmd_ty {
                                        PKT_TRANS_MGR => {
                                            let req_type = if payload.len() >= 24 {
                                                u16::from_le_bytes([payload[22], payload[23]])
                                            } else {
                                                0
                                            };
                                            let mut resp = Vec::new();
                                            match req_type {
                                                5 => {
                                                    events_conn
                                                        .lock()
                                                        .unwrap()
                                                        .push((conn_id, "TM:BEGIN".to_string()));
                                                    resp.push(0xE3);
                                                    resp.extend_from_slice(&11u16.to_le_bytes());
                                                    resp.push(8);
                                                    resp.push(8);
                                                    resp.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
                                                    resp.push(0);
                                                }
                                                7 => {
                                                    events_conn
                                                        .lock()
                                                        .unwrap()
                                                        .push((conn_id, "TM:COMMIT".to_string()));
                                                    resp.push(0xE3);
                                                    resp.extend_from_slice(&11u16.to_le_bytes());
                                                    resp.push(9);
                                                    resp.push(0);
                                                    resp.push(8);
                                                    resp.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
                                                }
                                                8 => {
                                                    events_conn
                                                        .lock()
                                                        .unwrap()
                                                        .push((conn_id, "TM:ROLLBACK".to_string()));
                                                    resp.push(0xE3);
                                                    resp.extend_from_slice(&11u16.to_le_bytes());
                                                    resp.push(10);
                                                    resp.push(0);
                                                    resp.push(8);
                                                    resp.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
                                                }
                                                _ => {
                                                    events_conn
                                                        .lock()
                                                        .unwrap()
                                                        .push((conn_id, "TM:SAVE".to_string()));
                                                }
                                            }
                                            append_done_token(&mut resp, 0xFD, 0, 0, 0);
                                            if stream
                                                .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                                                .await
                                                .is_err()
                                            {
                                                break;
                                            }
                                        }
                                        PKT_SQL_BATCH => {
                                            let batch = decode_utf16le_ascii_lossy(&payload);
                                            events_conn
                                                .lock()
                                                .unwrap()
                                                .push((conn_id, format!("B:{batch}")));
                                            let mut resp = Vec::new();
                                            append_done_token(&mut resp, 0xFD, 0, 0, 0);
                                            if stream
                                                .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                                                .await
                                                .is_err()
                                            {
                                                break;
                                            }
                                        }
                                        PKT_RPC => {
                                            let search = decode_utf16le_search_text(&payload);
                                            if search.contains("DROP_CONN") {
                                                events_conn
                                                    .lock()
                                                    .unwrap()
                                                    .push((conn_id, "R:DROP_CONN".to_string()));
                                                drop(stream);
                                                break;
                                            }
                                            if search.contains("SLOW_QUERY") {
                                                events_conn
                                                    .lock()
                                                    .unwrap()
                                                    .push((conn_id, "R:SLOW_QUERY".to_string()));
                                                let notified = release_slow_conn.notified();
                                                tokio::pin!(notified);
                                                slow_entered_conn.fetch_add(1, Ordering::Release);
                                                tokio::select! {
                                                    attn = read_tds_message(&mut stream) => {
                                                        match attn {
                                                            Ok((PKT_ATTENTION, _)) => {
                                                                events_conn
                                                                    .lock()
                                                                    .unwrap()
                                                                    .push((conn_id, "ATTENTION".to_string()));
                                                                let mut resp = Vec::new();
                                                                append_done_token(&mut resp, 0xFD, 0x0020, 0, 0);
                                                                if stream
                                                                    .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                                                                    .await
                                                                    .is_err()
                                                                {
                                                                    break;
                                                                }
                                                            }
                                                            _ => break,
                                                        }
                                                    }
                                                    () = &mut notified => {
                                                        let mut resp = Vec::new();
                                                        append_single_int_resultset(&mut resp, 42);
                                                        append_done_token(&mut resp, 0xFF, 0x0010, 0xC1, 1);
                                                        append_done_token(&mut resp, 0xFE, 0, 0, 0);
                                                        if stream
                                                            .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                                                            .await
                                                            .is_err()
                                                        {
                                                            break;
                                                        }
                                                    }
                                                }
                                                continue;
                                            }
                                            let label = if search.contains("SELECT 42") {
                                                "R:SELECT 42"
                                            } else if search.contains("SELECT 99") {
                                                "R:SELECT 99"
                                            } else if search.contains("SELECT 7") {
                                                "R:SELECT 7"
                                            } else if search.contains("INSERT INTO items VALUES (1)") {
                                                "R:INSERT INTO items VALUES (1)"
                                            } else if search.contains("SELECT 1") {
                                                "R:SELECT 1"
                                            } else if search.contains("SELECT") {
                                                "R:SELECT"
                                            } else {
                                                "R:DML"
                                            };
                                            events_conn
                                                .lock()
                                                .unwrap()
                                                .push((conn_id, label.to_string()));
                                            let mut resp = Vec::new();
                                            if search.contains("SELECT") {
                                                append_single_int_resultset(&mut resp, 42);
                                                append_done_token(&mut resp, 0xFF, 0x0010, 0xC1, 1);
                                                append_done_token(&mut resp, 0xFE, 0, 0, 0);
                                            } else {
                                                append_done_token(&mut resp, 0xFF, 0x0010, 0xC3, 1);
                                                append_done_token(&mut resp, 0xFE, 0, 0, 0);
                                            }
                                            if stream
                                                .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                                                .await
                                                .is_err()
                                            {
                                                break;
                                            }
                                        }
                                        PKT_ATTENTION => {
                                            events_conn
                                                .lock()
                                                .unwrap()
                                                .push((conn_id, "ATTENTION".to_string()));
                                            let mut resp = Vec::new();
                                            append_done_token(&mut resp, 0xFD, 0x0020, 0, 0);
                                            let _ = stream
                                                .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                                                .await;
                                        }
                                        _ => break,
                                    }
                                }
                            }));
                        }
                        () = notify_srv.notified() => break,
                    }
                }
                for task in tasks {
                    task.abort();
                }
            });
        });

        let addr = rx.recv().expect("server addr");
        Self {
            addr,
            events,
            slow_entered,
            release_slow,
            stop,
            notify,
            thread_handle: Some(thread_handle),
        }
    }
}

impl Drop for MockMssqlServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.notify.notify_waiters();
        if let Some(handle) = self.thread_handle.take() {
            let _ = handle.join();
        }
    }
}

#[test]
fn mssql_broker_v2_wire_and_tx_pinning_contract() {
    let srv = MockMssqlServer::start();
    let backend = MssqlBrokerBackend::new_capsule_backend();
    let dsn = format!(
        "mssql://sa:Secret123!@{}:{}/tempdb?encrypt=disabled",
        srv.addr.ip(),
        srv.addr.port()
    );
    assert!(backend.open_pool(&dsn, 0).is_err());
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");
    let opts = BrokerContractOptions {
        supports_named_params: false,
        supports_savepoints: true,
        supports_release_savepoint: false,
        probe_sql: "SELECT 1",
    };

    assert_broker_v2_wire_contract(&backend, pool_id, &opts);
    assert_broker_tx_pinning_contract(&backend, pool_id, &opts);

    // Verify server-side session pinning across SAVE TRANSACTION + ROLLBACK TRANSACTION sp1.
    let ev_start = srv.events.lock().unwrap().len();
    for (req_id, op, sql, sp) in [
        (101, DbRpcOp::Begin, None, None),
        (
            102,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (1)"),
            None,
        ),
        (103, DbRpcOp::Savepoint, None, Some("sp_ms")),
        (104, DbRpcOp::RollbackToSavepoint, None, Some("sp_ms")),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 1, 1, sql, sp))
            .expect("pinned op");
        assert_eq!(decode_response_status(&resp), (0, None));
    }
    let rel = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::ReleaseSavepoint, 105, 1, 1, None, Some("sp_ms")),
            )
            .expect("release savepoint"),
    );
    assert_eq!(rel.status, 1);
    assert_eq!(rel.err_class.as_deref(), Some("NotSupportedError"));
    let commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 106, 1, 1, None, None),
        )
        .expect("commit");
    assert_eq!(decode_response_status(&commit), (0, None));
    {
        let ev = srv.events.lock().unwrap();
        let slice = &ev[ev_start..];
        let begin_ev = slice
            .iter()
            .find(|(_, s)| s == "TM:BEGIN")
            .expect("TM:BEGIN");
        let exec_ev = slice
            .iter()
            .find(|(_, s)| s == "R:INSERT INTO items VALUES (1)")
            .expect("Execute DML");
        let commit_ev = slice
            .iter()
            .find(|(_, s)| s == "TM:COMMIT")
            .expect("TM:COMMIT");
        assert_eq!(exec_ev.0, begin_ev.0);
        assert_eq!(commit_ev.0, begin_ev.0);
    }

    // Verify higher-gen eviction issues server-side TM:ROLLBACK.
    let ev_before_evict = srv.events.lock().unwrap().len();
    assert_broker_higher_gen_eviction_contract(&backend, pool_id, 0, 6, &opts);
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            ev[ev_before_evict..]
                .iter()
                .any(|(_, s)| s == "TM:ROLLBACK"),
            "expected server-side TM:ROLLBACK during higher-gen eviction"
        );
    }

    // Verify barrier-synchronized concurrent slots pin distinct TDS sessions + Begin race.
    let conc_ev_start = srv.events.lock().unwrap().len();
    assert_broker_concurrent_slot_pinning_and_begin_race(&backend, pool_id, 2, 3, 4, &opts);
    {
        let ev = srv.events.lock().unwrap();
        let distinct_cids: BTreeMap<usize, usize> = ev[conc_ev_start..]
            .iter()
            .filter(|(_, s)| s == "TM:BEGIN")
            .fold(BTreeMap::new(), |mut acc, (cid, _)| {
                *acc.entry(*cid).or_insert(0) += 1;
                acc
            });
        assert!(
            distinct_cids.len() >= 2,
            "concurrent slots must pin distinct TDS sessions"
        );
    }

    backend.close_pool(pool_id);
}

#[test]
fn mssql_broker_evicts_broken_sessions_and_shares_clone_state() {
    let srv = MockMssqlServer::start();
    let backend = MssqlBrokerBackend::new_capsule_backend();
    let backend_clone = backend.clone();
    let dsn = format!(
        "mssql://sa:Secret123!@{}:{}/tempdb?encrypt=disabled",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 1).expect("open 1-session pool");

    let begin1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 400, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&begin1), (0, None));

    let broken_exec = backend_clone
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 401, 0, 1, Some("SELECT DROP_CONN"), None),
        )
        .unwrap();
    assert_ne!(decode_response_status(&broken_exec).0, 0);

    // Broken session must be evicted and its semaphore permit returned so gen=2 acquires a fresh session.
    let begin2 = backend_clone
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 402, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&begin2), (0, None));

    let ok_exec = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 403, 0, 2, Some("SELECT 7"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&ok_exec), (0, None));

    let commit2 = backend_clone
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 404, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&commit2), (0, None));

    {
        let ev = srv.events.lock().unwrap();
        let drop_cid = ev
            .iter()
            .find(|(_, s)| s == "R:DROP_CONN")
            .map(|(cid, _)| *cid)
            .expect("DROP_CONN logged");
        let fresh_cid = ev
            .iter()
            .find(|(_, s)| s == "R:SELECT 7")
            .map(|(cid, _)| *cid)
            .expect("SELECT 7 logged");
        let begin_cids: BTreeSet<usize> = ev
            .iter()
            .filter(|(_, s)| s == "TM:BEGIN")
            .map(|(cid, _)| *cid)
            .collect();
        assert_ne!(drop_cid, fresh_cid, "broken session must not be reused");
        assert_eq!(begin_cids.len(), 2);
    }

    backend.close_pool(pool_id);
}

#[test]
fn mssql_broker_cancel_isolates_per_slot_and_fences_stale() {
    let srv = MockMssqlServer::start();
    let backend = MssqlBrokerBackend::new_capsule_backend();
    let dsn = format!(
        "mssql://sa:Secret123!@{}:{}/tempdb?encrypt=disabled",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

    for (req_id, slot) in [(500, 0u32), (501, 1u32)] {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, req_id, slot, 2, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    let backend_a = backend.clone();
    let handle_a = thread::spawn(move || {
        backend_a
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, 502, 0, 2, Some("SELECT SLOW_QUERY"), None),
            )
            .unwrap()
    });
    let backend_b = backend.clone();
    let handle_b = thread::spawn(move || {
        backend_b
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, 503, 1, 2, Some("SELECT SLOW_QUERY"), None),
            )
            .unwrap()
    });

    let wait_deadline = std::time::Instant::now() + Duration::from_secs(5);
    while srv.slow_entered.load(Ordering::Acquire) < 2 {
        assert!(std::time::Instant::now() < wait_deadline);
        thread::sleep(Duration::from_millis(5));
    }

    let stale_cancel = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 504, 0, 1, None, None),
        )
        .unwrap();
    let (stale_status, stale_msg) = decode_response_status(&stale_cancel);
    assert_ne!(stale_status, 0);
    assert!(
        stale_msg
            .unwrap_or_default()
            .contains("stale lease generation")
    );
    assert_eq!(
        srv.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| s == "ATTENTION")
            .count(),
        0,
        "stale Cancel must not send TDS ATTENTION"
    );

    let cancel_slot0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 505, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel_slot0), (0, None));

    let resp_a = handle_a.join().expect("slot 0 thread join");
    let (status_a, msg_a) = decode_response_status(&resp_a);
    assert_ne!(status_a, 0, "slot 0 query must fail after targeted Cancel");
    assert!(
        msg_a.unwrap_or_default().to_lowercase().contains("cancel"),
        "slot 0 error should indicate cancellation"
    );
    assert!(!handle_b.is_finished());
    srv.release_slow.notify_waiters();

    let resp_b = handle_b.join().expect("slot 1 thread join");
    assert_eq!(decode_response_status(&resp_b), (0, None));

    let commit_b = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 506, 1, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&commit_b), (0, None));
    {
        let ev = srv.events.lock().unwrap();
        let attn_cids: Vec<usize> = ev
            .iter()
            .filter(|(_, s)| s == "ATTENTION")
            .map(|(cid, _)| *cid)
            .collect();
        assert_eq!(attn_cids.len(), 1);
        let commit_cid = ev
            .iter()
            .find(|(_, s)| s == "TM:COMMIT")
            .map(|(cid, _)| *cid)
            .expect("slot 1 TM:COMMIT logged");
        assert_ne!(attn_cids[0], commit_cid);
    }

    let rb_slot0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 507, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&rb_slot0), (0, None));

    // Malformed savepoint names with higher generation must be rejected before evicting active pin.
    let begin_sp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 510, 2, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&begin_sp), (0, None));
    for (req_id, op) in [
        (511, DbRpcOp::Savepoint),
        (512, DbRpcOp::RollbackToSavepoint),
    ] {
        let bad = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(op, req_id, 2, 99, None, Some("bad; DROP TABLE x")),
                )
                .unwrap(),
        );
        assert_eq!(bad.status, 1);
        assert_eq!(bad.err_class.as_deref(), Some("ProgrammingError"));
        assert!(
            bad.err_msg
                .as_deref()
                .unwrap_or("")
                .contains("invalid savepoint name")
        );
    }
    let commit_sp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 513, 2, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&commit_sp), (0, None));

    backend.close_pool(pool_id);
}

#[test]
fn mssql_concurrent_unpinned_slot_cancels_do_not_overwrite() {
    let srv = MockMssqlServer::start();
    let backend = MssqlBrokerBackend::new_capsule_backend();
    let dsn = format!(
        "mssql://sa:Pass123!@127.0.0.1:{}/master?encrypt=false&trust_server_certificate=true",
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

    // Two concurrent unpinned Execute calls on the same (slot=3, gen=1) must BOTH retain cancel
    // handles and BOTH receive TDS ATTENTION when Cancel(slot=3, gen=1) arrives.
    let (res_a, res_b) = std::thread::scope(|scope| {
        let be1 = &backend;
        let h1 = scope.spawn(move || {
            let resp = be1
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        610,
                        3,
                        1,
                        Some("SELECT 1 /* SLOW_QUERY */"),
                        None,
                    ),
                )
                .unwrap();
            decode_response_status(&resp)
        });
        let be2 = &backend;
        let h2 = scope.spawn(move || {
            let resp = be2
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        611,
                        3,
                        1,
                        Some("SELECT 1 /* SLOW_QUERY */"),
                        None,
                    ),
                )
                .unwrap();
            decode_response_status(&resp)
        });

        for _ in 0..200 {
            if srv.slow_entered.load(Ordering::Acquire) >= 2 {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            srv.slow_entered.load(Ordering::Acquire),
            2,
            "both concurrent unpinned queries must be in flight"
        );

        let cancel_resp = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 612, 3, 1, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&cancel_resp), (0, None));

        (h1.join().unwrap(), h2.join().unwrap())
    });

    assert_ne!(res_a.0, 0, "first concurrent query must be cancelled");
    assert_ne!(res_b.0, 0, "second concurrent query must be cancelled");
    {
        let ev = srv.events.lock().unwrap();
        let attn_cids: BTreeSet<usize> = ev
            .iter()
            .filter(|(_, s)| s == "ATTENTION")
            .map(|(cid, _)| *cid)
            .collect();
        assert_eq!(
            attn_cids.len(),
            2,
            "both concurrent unpinned connections on slot=3 must receive TDS ATTENTION"
        );
    }

    backend.close_pool(pool_id);
}
