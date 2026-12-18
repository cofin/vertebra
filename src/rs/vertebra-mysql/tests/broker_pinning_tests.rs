use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use _mysql::MySQLBrokerBackend;
use _mysql::client::DecodedCell;
use _mysql::codecs::{encode_binary_row_packet, encode_column_definition_41, encode_lenenc_int};
use _mysql::protocol::{
    CAP_CONNECT_WITH_DB, CAP_FOUND_ROWS, CAP_LONG_FLAG, CAP_LONG_PASSWORD, CAP_MULTI_RESULTS,
    CAP_MULTI_STATEMENTS, CAP_PLUGIN_AUTH, CAP_PLUGIN_AUTH_LENENC_CLIENT_DATA, CAP_PROTOCOL_41,
    CAP_PS_MULTI_RESULTS, CAP_SECURE_CONNECTION, CAP_TRANSACTIONS, HandshakeV10,
    decode_mysql_packet, encode_eof_packet, encode_mysql_packet, encode_ok_packet,
};
use mysql_async::consts::{ColumnType, StatusFlags};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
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

async fn read_mysql_packet(stream: &mut TcpStream, buf: &mut Vec<u8>) -> Option<(u8, Vec<u8>)> {
    loop {
        if let Some((seq, payload, total)) = decode_mysql_packet(buf) {
            let owned = payload.to_vec();
            buf.drain(..total);
            return Some((seq, owned));
        }
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

async fn write_mysql_packet(
    stream: &mut TcpStream,
    seq: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    let pkt = encode_mysql_packet(seq, payload);
    stream.write_all(&pkt).await?;
    stream.flush().await
}

fn encode_err_packet(code: u16, sqlstate: &[u8; 5], msg: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + msg.len());
    out.push(0xFF);
    out.extend_from_slice(&code.to_le_bytes());
    out.push(b'#');
    out.extend_from_slice(sqlstate);
    out.extend_from_slice(msg.as_bytes());
    out
}

struct MockMySqlServer {
    addr: SocketAddr,
    events: Arc<Mutex<Vec<(usize, String)>>>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    thread_handle: Option<thread::JoinHandle<()>>,
}

impl MockMySqlServer {
    fn start() -> Self {
        let events = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let (tx, rx) = std::sync::mpsc::channel();

        let events_srv = Arc::clone(&events);
        let stop_srv = Arc::clone(&stop);
        let notify_srv = Arc::clone(&notify);

        let thread_handle = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio rt");
            rt.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
                tx.send(listener.local_addr().expect("addr")).expect("send");
                let next_cid = Arc::new(AtomicUsize::new(1));
                loop {
                    tokio::select! {
                        _ = notify_srv.notified() => break,
                        accept_res = listener.accept() => {
                            let Ok((mut stream, _)) = accept_res else { break; };
                            if stop_srv.load(Ordering::Acquire) {
                                break;
                            }
                            let cid = next_cid.fetch_add(1, Ordering::AcqRel);
                            let ev = Arc::clone(&events_srv);
                            let stop_conn = Arc::clone(&stop_srv);
                            tokio::spawn(async move {
                                let _ = stream.set_nodelay(true);
                                let caps = CAP_LONG_PASSWORD
                                    | CAP_FOUND_ROWS
                                    | CAP_LONG_FLAG
                                    | CAP_CONNECT_WITH_DB
                                    | CAP_PROTOCOL_41
                                    | CAP_TRANSACTIONS
                                    | CAP_SECURE_CONNECTION
                                    | CAP_MULTI_STATEMENTS
                                    | CAP_MULTI_RESULTS
                                    | CAP_PS_MULTI_RESULTS
                                    | CAP_PLUGIN_AUTH
                                    | CAP_PLUGIN_AUTH_LENENC_CLIENT_DATA;
                                let hs = HandshakeV10 {
                                    protocol_version: 10,
                                    server_version: "8.4.0-VertebraMock".to_string(),
                                    connection_id: cid as u32,
                                    nonce: *b"12345678901234567890",
                                    capability_flags: caps,
                                    character_set: 45,
                                    status_flags: StatusFlags::SERVER_STATUS_AUTOCOMMIT.bits(),
                                    auth_plugin_name: "caching_sha2_password".to_string(),
                                };
                                if write_mysql_packet(&mut stream, 0, &hs.encode_payload()).await.is_err() {
                                    return;
                                }
                                let mut read_buf = Vec::new();
                                let Some((auth_seq, _)) = read_mysql_packet(&mut stream, &mut read_buf).await else {
                                    return;
                                };
                                let ok_auth = encode_ok_packet(
                                    0,
                                    0,
                                    StatusFlags::SERVER_STATUS_AUTOCOMMIT.bits(),
                                    0,
                                );
                                if write_mysql_packet(&mut stream, auth_seq.wrapping_add(1), &ok_auth)
                                    .await
                                    .is_err()
                                {
                                    return;
                                }

                                let mut in_tx = false;
                                let mut fail_next_commit = false;
                                let mut fail_next_rollback = false;
                                let mut next_stmt_id = 1u32;
                                let mut stmts: HashMap<u32, String> = HashMap::new();

                                while !stop_conn.load(Ordering::Acquire) {
                                    let Some((seq, payload)) = read_mysql_packet(&mut stream, &mut read_buf).await else {
                                        break;
                                    };
                                    if payload.is_empty() {
                                        break;
                                    }
                                    let mut out_seq = seq.wrapping_add(1);
                                    let status_flags = |tx: bool| {
                                        let mut f = StatusFlags::SERVER_STATUS_AUTOCOMMIT.bits();
                                        if tx {
                                            f |= StatusFlags::SERVER_STATUS_IN_TRANS.bits();
                                        }
                                        f
                                    };
                                    match payload[0] {
                                        0x01 => break,
                                        0x02 | 0x0E | 0x1A | 0x1F => {
                                            if payload[0] == 0x1F {
                                                in_tx = false;
                                                stmts.clear();
                                            }
                                            let ok = encode_ok_packet(0, 0, status_flags(in_tx), 0);
                                            if write_mysql_packet(&mut stream, out_seq, &ok).await.is_err() {
                                                break;
                                            }
                                        }
                                        0x03 => {
                                            let sql = String::from_utf8_lossy(&payload[1..]).into_owned();
                                            let upper = sql.trim().to_ascii_uppercase();
                                            ev.lock().unwrap().push((cid, format!("Q:{sql}")));
                                            if upper == "COMMIT" && fail_next_commit {
                                                fail_next_commit = false;
                                                let err = encode_err_packet(
                                                    1213,
                                                    b"40001",
                                                    "mock commit failure",
                                                );
                                                if write_mysql_packet(&mut stream, out_seq, &err)
                                                    .await
                                                    .is_err()
                                                {
                                                    break;
                                                }
                                                continue;
                                            }
                                            if upper == "ROLLBACK" && fail_next_rollback {
                                                fail_next_rollback = false;
                                                let err = encode_err_packet(
                                                    1205,
                                                    b"HY000",
                                                    "mock rollback failure",
                                                );
                                                if write_mysql_packet(&mut stream, out_seq, &err)
                                                    .await
                                                    .is_err()
                                                {
                                                    break;
                                                }
                                                continue;
                                            }
                                            if upper.starts_with("START TRANSACTION") || upper == "BEGIN" {
                                                in_tx = true;
                                            } else if upper == "COMMIT" || upper == "ROLLBACK" {
                                                in_tx = false;
                                            }
                                            let ok = encode_ok_packet(0, 0, status_flags(in_tx), 0);
                                            if write_mysql_packet(&mut stream, out_seq, &ok).await.is_err() {
                                                break;
                                            }
                                        }
                                        0x16 => {
                                            let sql = String::from_utf8_lossy(&payload[1..]).into_owned();
                                            let stmt_id = next_stmt_id;
                                            next_stmt_id += 1;
                                            let is_select = sql.trim_start().to_ascii_uppercase().starts_with("SELECT");
                                            stmts.insert(stmt_id, sql);
                                            let num_cols: u16 = if is_select { 1 } else { 0 };
                                            let mut prep_ok = Vec::with_capacity(12);
                                            prep_ok.push(0x00);
                                            prep_ok.extend_from_slice(&stmt_id.to_le_bytes());
                                            prep_ok.extend_from_slice(&num_cols.to_le_bytes());
                                            prep_ok.extend_from_slice(&0u16.to_le_bytes());
                                            prep_ok.push(0x00);
                                            prep_ok.extend_from_slice(&0u16.to_le_bytes());
                                            if write_mysql_packet(&mut stream, out_seq, &prep_ok).await.is_err() {
                                                break;
                                            }
                                            out_seq = out_seq.wrapping_add(1);
                                            if is_select {
                                                let col = encode_column_definition_41(
                                                    "vtb",
                                                    "vtb",
                                                    "val",
                                                    ColumnType::MYSQL_TYPE_LONGLONG as u8,
                                                    0,
                                                    0,
                                                );
                                                if write_mysql_packet(&mut stream, out_seq, &col).await.is_err() {
                                                    break;
                                                }
                                                out_seq = out_seq.wrapping_add(1);
                                                let eof = encode_eof_packet(0, status_flags(in_tx));
                                                if write_mysql_packet(&mut stream, out_seq, &eof).await.is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                        0x17 => {
                                            let stmt_id = u32::from_le_bytes([
                                                payload[1], payload[2], payload[3], payload[4],
                                            ]);
                                            let sql = stmts
                                                .get(&stmt_id)
                                                .cloned()
                                                .unwrap_or_else(|| format!("stmt#{stmt_id}"));
                                            let is_select = sql.trim_start().to_ascii_uppercase().starts_with("SELECT");
                                            if sql.trim().eq_ignore_ascii_case("ARM_FAIL_COMMIT") {
                                                fail_next_commit = true;
                                            } else if sql.trim().eq_ignore_ascii_case("ARM_FAIL_ROLLBACK") {
                                                fail_next_rollback = true;
                                            }
                                            ev.lock().unwrap().push((cid, format!("E:{sql}")));
                                            if is_select {
                                                let mut cnt = Vec::new();
                                                encode_lenenc_int(1, &mut cnt);
                                                if write_mysql_packet(&mut stream, out_seq, &cnt).await.is_err() {
                                                    break;
                                                }
                                                out_seq = out_seq.wrapping_add(1);
                                                let col = encode_column_definition_41(
                                                    "vtb",
                                                    "vtb",
                                                    "val",
                                                    ColumnType::MYSQL_TYPE_LONGLONG as u8,
                                                    0,
                                                    0,
                                                );
                                                if write_mysql_packet(&mut stream, out_seq, &col).await.is_err() {
                                                    break;
                                                }
                                                out_seq = out_seq.wrapping_add(1);
                                                let eof1 = encode_eof_packet(0, status_flags(in_tx));
                                                if write_mysql_packet(&mut stream, out_seq, &eof1).await.is_err() {
                                                    break;
                                                }
                                                out_seq = out_seq.wrapping_add(1);
                                                let row = encode_binary_row_packet(
                                                    &[DecodedCell::Int(1)],
                                                    &[(
                                                        "val".to_string(),
                                                        ColumnType::MYSQL_TYPE_LONGLONG as u8,
                                                    )],
                                                );
                                                if write_mysql_packet(&mut stream, out_seq, &row).await.is_err() {
                                                    break;
                                                }
                                                out_seq = out_seq.wrapping_add(1);
                                                let eof2 = encode_eof_packet(0, status_flags(in_tx));
                                                if write_mysql_packet(&mut stream, out_seq, &eof2).await.is_err() {
                                                    break;
                                                }
                                            } else {
                                                let ok = encode_ok_packet(1, 0, status_flags(in_tx), 0);
                                                if write_mysql_packet(&mut stream, out_seq, &ok).await.is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                        0x19 => {
                                            if payload.len() >= 5 {
                                                let stmt_id = u32::from_le_bytes([
                                                    payload[1], payload[2], payload[3], payload[4],
                                                ]);
                                                stmts.remove(&stmt_id);
                                            }
                                        }
                                        _ => {
                                            let ok = encode_ok_packet(0, 0, status_flags(in_tx), 0);
                                            if write_mysql_packet(&mut stream, out_seq, &ok).await.is_err() {
                                                break;
                                            }
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
            });
        });

        let addr = rx.recv().expect("server addr");
        Self {
            addr,
            events,
            stop,
            notify,
            thread_handle: Some(thread_handle),
        }
    }
}

impl Drop for MockMySqlServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.notify.notify_waiters();
        if let Some(h) = self.thread_handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn mysql_broker_backend_pins_generations_handles_idle_rollback_and_drains_on_close() {
    let srv = MockMySqlServer::start();
    let backend = MySQLBrokerBackend::new();
    let dsn = format!(
        "mysql://root@{}:{}/prod?ssl_mode=disable",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 2).expect("open pool");

    let idle_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 1, 0, 1, None, None),
        )
        .expect("idle rollback ok");
    assert_eq!(decode_response_status(&idle_rb).0, 0);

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
            .find(|(_, s)| s == "Q:START TRANSACTION")
            .expect("START TRANSACTION logged");
        let exec_ev = ev
            .iter()
            .find(|(_, s)| s == "E:INSERT INTO items VALUES (1)")
            .expect("Execute DML logged");
        let sel_ev = ev
            .iter()
            .find(|(_, s)| s == "E:SELECT 1")
            .expect("Execute SELECT logged");
        let sp_ev = ev
            .iter()
            .find(|(_, s)| s == "Q:SAVEPOINT `sp1`")
            .expect("SAVEPOINT logged");
        let rb_sp_ev = ev
            .iter()
            .find(|(_, s)| s == "Q:ROLLBACK TO SAVEPOINT `sp1`")
            .expect("ROLLBACK TO SAVEPOINT logged");
        let commit_ev = ev
            .iter()
            .find(|(_, s)| s == "Q:COMMIT")
            .expect("COMMIT logged");
        assert_eq!(exec_ev.0, begin_ev.0);
        assert_eq!(sel_ev.0, begin_ev.0);
        assert_eq!(sp_ev.0, begin_ev.0);
        assert_eq!(rb_sp_ev.0, begin_ev.0);
        assert_eq!(commit_ev.0, begin_ev.0);
        begin_ev.0
    };
    assert!(pin_conn_id >= 1);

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

    let double_b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 16, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&double_b2).0, 0);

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
            .filter(|(_, (_, s))| s == "Q:START TRANSACTION")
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

    let b_stale = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 18, 0, 4, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_stale).0, 0);
    let ev_before_evict = srv.events.lock().unwrap().len();
    let evicted = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 19, 0, 5, Some("SELECT 99"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&evicted).0, 0);
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            ev[ev_before_evict..].iter().any(|(_, s)| s == "Q:ROLLBACK"),
            "higher-gen Execute must rollback stale pinned transaction"
        );
    }

    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 20, 0, 6, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_close).0, 0);
    let ev_before_close = srv.events.lock().unwrap().len();
    let close_start = std::time::Instant::now();
    backend.close_pool(pool_id);
    assert!(
        close_start.elapsed() < std::time::Duration::from_secs(2),
        "close_pool must drain active pinned connections immediately"
    );
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            ev[ev_before_close..].iter().any(|(_, s)| s == "Q:ROLLBACK"),
            "close_pool must rollback active pinned transaction"
        );
    }
}

#[test]
fn mysql_broker_begin_fencing_idle_errors_and_concurrent_slots() {
    let srv = MockMySqlServer::start();
    let backend = MySQLBrokerBackend::new();
    let dsn = format!(
        "mysql://root@{}:{}/prod?ssl_mode=disable",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 100, 0, 0, None, None),
            )
            .is_err()
    );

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
            .filter(|(_, s)| s == "Q:START TRANSACTION")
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
fn mysql_broker_disconnects_dirty_conn_on_failed_commit_and_rollback() {
    let srv = MockMySqlServer::start();
    let backend = MySQLBrokerBackend::new();
    let dsn = format!(
        "mysql://root@{}:{}/prod?ssl_mode=disable",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 1).expect("open pool");

    // 1. Failed COMMIT must disconnect the connection rather than returning it to the pool.
    let b1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 1, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b1), (0, None));
    let arm_c = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 2, 0, 1, Some("ARM_FAIL_COMMIT"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&arm_c), (0, None));
    let failed_commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 3, 0, 1, None, None),
        )
        .unwrap();
    let (fc_status, fc_msg) = decode_response_status(&failed_commit);
    assert_ne!(fc_status, 0);
    assert!(fc_msg.unwrap_or_default().contains("mock commit failure"));

    let next_after_commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 4, 0, 0, Some("SELECT 101"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&next_after_commit), (0, None));

    // 2. Failed ROLLBACK must also disconnect the connection rather than returning it to the pool.
    let b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 5, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b2), (0, None));
    let arm_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 6, 0, 2, Some("ARM_FAIL_ROLLBACK"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&arm_rb), (0, None));
    let failed_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 7, 0, 2, None, None),
        )
        .unwrap();
    let (frb_status, frb_msg) = decode_response_status(&failed_rb);
    assert_ne!(frb_status, 0);
    assert!(
        frb_msg
            .unwrap_or_default()
            .contains("mock rollback failure")
    );

    let next_after_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 8, 0, 0, Some("SELECT 102"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&next_after_rb), (0, None));

    {
        let ev = srv.events.lock().unwrap();
        let dirty_commit_cid = ev
            .iter()
            .find(|(_, s)| s == "E:ARM_FAIL_COMMIT")
            .expect("ARM_FAIL_COMMIT logged")
            .0;
        let clean_after_commit_cid = ev
            .iter()
            .find(|(_, s)| s == "E:SELECT 101")
            .expect("SELECT 101 logged")
            .0;
        assert_ne!(
            dirty_commit_cid, clean_after_commit_cid,
            "failed COMMIT connection must be disconnected, not reused"
        );

        let dirty_rb_cid = ev
            .iter()
            .find(|(_, s)| s == "E:ARM_FAIL_ROLLBACK")
            .expect("ARM_FAIL_ROLLBACK logged")
            .0;
        let clean_after_rb_cid = ev
            .iter()
            .find(|(_, s)| s == "E:SELECT 102")
            .expect("SELECT 102 logged")
            .0;
        assert_ne!(
            dirty_rb_cid, clean_after_rb_cid,
            "failed ROLLBACK connection must be disconnected, not reused"
        );
    }

    backend.close_pool(pool_id);
}

#[test]
fn mysql_broker_cancel_is_per_lease_scoped_and_fences_stale_generations() {
    let srv = MockMySqlServer::start();
    let backend = MySQLBrokerBackend::new();
    let dsn = format!(
        "mysql://root@{}:{}/prod?ssl_mode=disable",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

    // Pin two concurrent slots on distinct connections.
    let b0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 1, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b0), (0, None));
    let b1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 2, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b1), (0, None));

    let (cid0, cid1) = {
        let ev = srv.events.lock().unwrap();
        let begins: Vec<usize> = ev
            .iter()
            .filter(|(_, s)| s == "Q:START TRANSACTION")
            .map(|(cid, _)| *cid)
            .collect();
        assert_eq!(begins.len(), 2);
        assert_ne!(begins[0], begins[1]);
        (begins[0], begins[1])
    };

    // Cancel slot=0, gen=1: must emit KILL QUERY <cid0> ONLY (never cid1).
    let ev_before_cancel = srv.events.lock().unwrap().len();
    let cancel0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 3, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel0), (0, None));
    {
        let ev = srv.events.lock().unwrap();
        let kills: Vec<&str> = ev[ev_before_cancel..]
            .iter()
            .filter(|(_, s)| s.starts_with("Q:KILL QUERY "))
            .map(|(_, s)| s.as_str())
            .collect();
        assert_eq!(kills, vec![format!("Q:KILL QUERY {cid0}").as_str()]);
    }

    // Advance slot=0 to gen=2; stale Cancel(slot=0, gen=1) must be rejected without KILL QUERY.
    let b0_g2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 4, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b0_g2), (0, None));

    let ev_before_stale = srv.events.lock().unwrap().len();
    let stale_cancel = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 5, 0, 1, None, None),
        )
        .unwrap();
    let (sc_st, sc_msg) = decode_response_status(&stale_cancel);
    assert_ne!(sc_st, 0);
    assert!(
        sc_msg
            .unwrap_or_default()
            .contains("stale lease generation")
    );
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            !ev[ev_before_stale..]
                .iter()
                .any(|(_, s)| s.starts_with("Q:KILL QUERY ")),
            "stale Cancel must not issue KILL QUERY"
        );
    }

    // Cancel slot=1, gen=1 still targets cid1 specifically.
    let ev_before_cancel1 = srv.events.lock().unwrap().len();
    let cancel1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 6, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel1), (0, None));
    {
        let ev = srv.events.lock().unwrap();
        let kills: Vec<&str> = ev[ev_before_cancel1..]
            .iter()
            .filter(|(_, s)| s.starts_with("Q:KILL QUERY "))
            .map(|(_, s)| s.as_str())
            .collect();
        assert_eq!(kills, vec![format!("Q:KILL QUERY {cid1}").as_str()]);
    }

    backend.close_pool(pool_id);
}
