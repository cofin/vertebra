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
use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader, DbRpcOp};
use vertebra_db::BrokerPoolBackend;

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
                                            } else if search.contains("SELECT 1") {
                                                "R:SELECT 1"
                                            } else if search.contains("INSERT INTO items VALUES (1)") {
                                                "R:INSERT INTO items VALUES (1)"
                                            } else if search.contains("INSERT INTO bad VALUES (1)") {
                                                "R:INSERT INTO bad VALUES (1)"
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
fn mssql_broker_pins_per_lease_fences_generations_and_isolates_unleased() {
    let srv = MockMssqlServer::start();
    let backend = MssqlBrokerBackend::new_capsule_backend();
    let dsn = format!(
        "mssql://sa:Secret123!@{}:{}/tempdb?encrypt=disabled",
        srv.addr.ip(),
        srv.addr.port()
    );
    assert!(backend.open_pool(&dsn, 0).is_err());
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

    // 1. Idle Rollback(None) succeeds idempotently without touching any session.
    let idle_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 1, 0, 1, None, None),
        )
        .expect("idle rollback ok");
    assert_eq!(decode_response_status(&idle_rb), (0, None));

    // 2. Full pinned lifecycle on (slot=0, gen=1):
    // Begin -> Execute (DML) -> Execute (SELECT) -> Savepoint -> Rollback(sp1) -> Commit.
    for (req_id, op, sql, sp) in [
        (2, DbRpcOp::Begin, None, None),
        (
            3,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (1)"),
            None,
        ),
        (4, DbRpcOp::Execute, Some("SELECT 1"), None),
        (5, DbRpcOp::Savepoint, None, Some("sp1")),
        (6, DbRpcOp::Rollback, None, Some("sp1")),
        (7, DbRpcOp::Commit, None, None),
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
            .find(|(_, s)| s == "TM:BEGIN")
            .expect("TM:BEGIN logged");
        let dml_ev = ev
            .iter()
            .find(|(_, s)| s == "R:INSERT INTO items VALUES (1)")
            .expect("DML Execute logged");
        let select_ev = ev
            .iter()
            .find(|(_, s)| s == "R:SELECT 1")
            .expect("SELECT Execute logged");
        let sp_ev = ev
            .iter()
            .find(|(_, s)| s.contains("SAVE TRANSACTION [sp1]"))
            .expect("SAVE TRANSACTION logged");
        let rb_sp_ev = ev
            .iter()
            .find(|(_, s)| s.contains("ROLLBACK TRANSACTION [sp1]"))
            .expect("ROLLBACK TRANSACTION [sp1] logged");
        let commit_ev = ev
            .iter()
            .find(|(_, s)| s == "TM:COMMIT")
            .expect("TM:COMMIT logged");
        assert_eq!(dml_ev.0, begin_ev.0);
        assert_eq!(select_ev.0, begin_ev.0);
        assert_eq!(sp_ev.0, begin_ev.0);
        assert_eq!(rb_sp_ev.0, begin_ev.0);
        assert_eq!(commit_ev.0, begin_ev.0);
        begin_ev.0
    };
    assert!(pin_conn_id >= 1);

    // 3. Generation fencing on (slot=0, gen=2):
    // Unleased (0, 0) runs on an independent session while gen=2 holds its pinned transaction.
    let b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 10, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b2), (0, None));

    let unleased = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 11, 0, 0, Some("SELECT 42"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&unleased), (0, None));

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
    assert_eq!(decode_response_status(&double_b2), (0, None));

    // Bumped generation Rollback (gen=3 >= pinned_gen=2) rolls back expired lease.
    let reclaim_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 17, 0, 3, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&reclaim_rb), (0, None));

    {
        let ev = srv.events.lock().unwrap();
        let begin_positions: Vec<(usize, usize)> = ev
            .iter()
            .enumerate()
            .filter(|(_, (_, s))| s == "TM:BEGIN")
            .map(|(idx, (cid, _))| (idx, *cid))
            .collect();
        let (unleased_idx, unleased_cid) = ev
            .iter()
            .enumerate()
            .find(|(_, (_, s))| s == "R:SELECT 42")
            .map(|(idx, (cid, _))| (idx, *cid))
            .expect("unleased SELECT 42 logged");
        assert!(begin_positions.len() >= 3);
        let (gen2_begin_idx, gen2_begin_cid) = begin_positions[1];
        let (double_begin_idx, _) = begin_positions[2];
        assert!(gen2_begin_idx < unleased_idx && unleased_idx < double_begin_idx);
        assert_ne!(unleased_cid, gen2_begin_cid);
        assert!(!ev.iter().any(|(_, s)| s == "R:INSERT INTO bad VALUES (1)"));
        let rb_count = ev.iter().filter(|(_, s)| s == "TM:ROLLBACK").count();
        assert!(
            rb_count >= 2,
            "expected rollback for double-begin and bumped gen"
        );
    }

    // 4. Higher generation Execute evicts stale leftover pinned session before running autocommit.
    let b_stale = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 18, 0, 4, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_stale), (0, None));
    let ev_before_evict = srv.events.lock().unwrap().len();
    let evicted = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 19, 0, 5, Some("SELECT 99"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&evicted), (0, None));
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            ev[ev_before_evict..]
                .iter()
                .any(|(_, s)| s == "TM:ROLLBACK"),
            "higher-gen Execute must roll back stale pinned transaction"
        );
    }

    // 5. close_pool drains active pinned transaction without stalling.
    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 20, 0, 6, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_close), (0, None));
    let ev_before_close = srv.events.lock().unwrap().len();
    let close_start = std::time::Instant::now();
    backend.close_pool(pool_id);
    assert!(
        close_start.elapsed() < Duration::from_secs(2),
        "close_pool must drain active pinned sessions immediately"
    );
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            ev[ev_before_close..]
                .iter()
                .any(|(_, s)| s == "TM:ROLLBACK"),
            "close_pool must roll back active pinned transaction"
        );
    }
}

#[test]
fn mssql_broker_begin_fencing_idle_errors_and_concurrent_slots() {
    let srv = MockMssqlServer::start();
    let backend = MssqlBrokerBackend::new(4, 0, 16).expect("create broker");
    let dsn = format!(
        "mssql://sa:Secret123!@{}:{}/tempdb?encrypt=disabled",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

    // Begin with gen=0 must be rejected cleanly before acquiring any session.
    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 100, 0, 0, None, None),
            )
            .is_err()
    );

    // Idle Commit, Savepoint, and Rollback-to-savepoint fail with clear errors.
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

    // Two interleaved/concurrent workers on (slot=0, gen=1) and (slot=1, gen=1) with max_size = 4
    // pin distinct TDS sessions.
    let conc_ev_start = srv.events.lock().unwrap().len();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for slot in [0u32, 1u32] {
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
    {
        let ev = srv.events.lock().unwrap();
        let distinct_cids: BTreeMap<usize, usize> = ev[conc_ev_start..]
            .iter()
            .filter(|(_, s)| s == "TM:BEGIN")
            .fold(BTreeMap::new(), |mut acc, (cid, _)| {
                *acc.entry(*cid).or_insert(0) += 1;
                acc
            });
        assert_eq!(
            distinct_cids.len(),
            2,
            "concurrent (slot=0, gen=1) and (slot=1, gen=1) must pin distinct TDS sessions"
        );
    }

    // Active gen=5 transaction on slot 0 rejects stale Begin(gen=2) and ignores unleased Rollback(gen=0).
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

    // Higher-gen Commit, Savepoint, and Rollback-to-savepoint evict stale transaction.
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
                ev[ev_before..].iter().any(|(_, s)| s == "TM:ROLLBACK"),
                "expected server-side TM:ROLLBACK during eviction of gen={stale_gen}"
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
                .contains("stale lease generation")
        );
    }

    // Barrier-synchronized same-slot Begin race between gen=10 and gen=11 settles on gen=11.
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

    // Pin (slot=0, gen=1) and trigger a mid-stream socket drop to mark session broken.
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

    let close_resp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Close, 405, 0, 0, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&close_resp), (0, None));
}

#[test]
fn mssql_broker_cancel_isolates_per_slot_fences_stale_and_validates_savepoints() {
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
        assert!(
            std::time::Instant::now() < wait_deadline,
            "timed out waiting for both slow queries to reach mock server"
        );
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

    assert!(
        !handle_b.is_finished(),
        "cancelling slot 0 must not cancel slot 1"
    );
    srv.release_slow.notify_waiters();

    let resp_b = handle_b.join().expect("slot 1 thread join");
    assert_eq!(
        decode_response_status(&resp_b),
        (0, None),
        "slot 1 query must complete normally after slot 0 Cancel"
    );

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
        assert_eq!(
            attn_cids.len(),
            1,
            "exactly one connection should receive TDS ATTENTION"
        );
        let commit_cid = ev
            .iter()
            .find(|(_, s)| s == "TM:COMMIT")
            .map(|(cid, _)| *cid)
            .expect("slot 1 TM:COMMIT logged");
        assert_ne!(
            attn_cids[0], commit_cid,
            "ATTENTION must target slot 0, not slot 1"
        );
    }

    let rb_slot0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 507, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&rb_slot0), (0, None));

    // Malformed savepoint names must be rejected before lookup_pinned_action so they cannot
    // bump high_water_gen or evict an active lower-generation pinned transaction.
    let begin_sp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 510, 2, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&begin_sp), (0, None));

    for (req_id, op) in [(511, DbRpcOp::Savepoint), (512, DbRpcOp::Rollback)] {
        let bad = backend
            .execute(
                pool_id,
                &encode_request_frame(op, req_id, 2, 99, None, Some("bad; DROP TABLE x")),
            )
            .unwrap();
        let (st, msg) = decode_response_status(&bad);
        assert_ne!(st, 0);
        assert!(
            msg.unwrap_or_default()
                .contains("invalid SQL Server savepoint identifier")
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
