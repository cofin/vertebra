use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use _sybase::broker::SybaseBrokerBackend;
use _sybase::tds::login::TDS_LOG_SUCCEED;
use _sybase::tds::packet::{
    DEFAULT_MAX_MESSAGE_BYTES, PacketType, TdsPacketStream, write_tds_message,
};
use _sybase::tds::requests::{
    TDS_DYN_DEALLOC, TDS_DYN_EXEC, TDS_DYN_PREPARE, TDS_TOKEN_DYNAMIC, TDS_TOKEN_LANGUAGE,
};
use _sybase::tds::tokens::DoneStatus;
use tokio::net::TcpListener;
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

fn encode_request_frame_with_params(
    op: DbRpcOp,
    request_id: u64,
    lease_slot: u32,
    lease_generation: u64,
    sql: Option<&str>,
    params: &[u64],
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
    assert!(params.len() <= 15);
    out.push(0x90 | (params.len() as u8));
    for p in params {
        mp_write_u64(&mut out, *p);
    }
    mp_write_opt_str(&mut out, savepoint);
    mp_write_u64(&mut out, 0);
    out
}

fn encode_request_frame(
    op: DbRpcOp,
    request_id: u64,
    lease_slot: u32,
    lease_generation: u64,
    sql: Option<&str>,
    savepoint: Option<&str>,
) -> Vec<u8> {
    encode_request_frame_with_params(
        op,
        request_id,
        lease_slot,
        lease_generation,
        sql,
        &[],
        savepoint,
    )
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

fn push_done(buf: &mut Vec<u8>, status: u16, count: i32) {
    buf.push(0xFD);
    buf.extend_from_slice(&status.to_le_bytes());
    buf.extend_from_slice(&0_u16.to_le_bytes());
    buf.extend_from_slice(&count.to_le_bytes());
}

fn push_eed(buf: &mut Vec<u8>, msgno: i32, severity: u8, sqlstate: &str, message: &str) {
    let mut body = Vec::new();
    body.extend_from_slice(&msgno.to_le_bytes());
    body.push(1);
    body.push(severity);
    body.push(sqlstate.len() as u8);
    body.extend_from_slice(sqlstate.as_bytes());
    body.push(0);
    body.extend_from_slice(&1_u16.to_le_bytes());
    body.extend_from_slice(&(message.len() as u16).to_le_bytes());
    body.extend_from_slice(message.as_bytes());
    body.push(3);
    body.extend_from_slice(b"ASE");
    body.push(0);
    body.extend_from_slice(&1_u16.to_le_bytes());

    buf.push(0xE5);
    buf.extend_from_slice(&(body.len() as u16).to_le_bytes());
    buf.extend_from_slice(&body);
}

fn push_login_ok(buf: &mut Vec<u8>) {
    let mut env_db = vec![1, 6];
    env_db.extend_from_slice(b"master");
    env_db.push(0);
    buf.push(0xE3);
    buf.extend_from_slice(&(env_db.len() as u16).to_le_bytes());
    buf.extend_from_slice(&env_db);

    let mut env_pkt = vec![4, 4];
    env_pkt.extend_from_slice(b"4096");
    env_pkt.push(3);
    env_pkt.extend_from_slice(b"512");
    buf.push(0xE3);
    buf.extend_from_slice(&(env_pkt.len() as u16).to_le_bytes());
    buf.extend_from_slice(&env_pkt);

    let mut ack = vec![TDS_LOG_SUCCEED, 5, 0, 0, 0, 3];
    ack.extend_from_slice(b"ASE");
    ack.extend_from_slice(&[16, 0, 0, 0]);
    buf.push(0xAD);
    buf.extend_from_slice(&(ack.len() as u16).to_le_bytes());
    buf.extend_from_slice(&ack);

    push_done(buf, 0, 0);
}

struct MockSybaseServer {
    addr: SocketAddr,
    events: Arc<Mutex<Vec<(usize, String)>>>,
    closed_conns: Arc<Mutex<Vec<usize>>>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    thread_handle: Option<thread::JoinHandle<()>>,
}

impl MockSybaseServer {
    fn start() -> Self {
        let events = Arc::new(Mutex::new(Vec::new()));
        let closed_conns = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let (tx, rx) = std::sync::mpsc::channel();

        let events_srv = Arc::clone(&events);
        let closed_srv = Arc::clone(&closed_conns);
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
                            let _ = stream.set_nodelay(true);
                            let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                            let log = Arc::clone(&events_srv);
                            let closed_log = Arc::clone(&closed_srv);
                            tasks.push(tokio::spawn(async move {
                                let mut pkt = TdsPacketStream::new();
                                let Ok((PacketType::Login, _, _)) = pkt
                                    .read_full_message(&mut stream, DEFAULT_MAX_MESSAGE_BYTES)
                                    .await
                                else {
                                    return;
                                };
                                let mut login_reply = Vec::new();
                                push_login_ok(&mut login_reply);
                                if write_tds_message(&mut stream, PacketType::Reply, &login_reply, 512)
                                    .await
                                    .is_err()
                                {
                                    return;
                                }

                                let mut in_xact = false;
                                let mut fail_next_rollback = false;

                                while let Ok((pt, _, body)) = pkt
                                    .read_full_message(&mut stream, DEFAULT_MAX_MESSAGE_BYTES)
                                    .await
                                {
                                    if pt == PacketType::Attention {
                                        log.lock().unwrap().push((conn_id, "ATTN".to_string()));
                                        let mut reply = Vec::new();
                                        let status = if in_xact {
                                            DoneStatus::ATTN | DoneStatus::INXACT
                                        } else {
                                            DoneStatus::ATTN
                                        };
                                        push_done(&mut reply, status, 0);
                                        if write_tds_message(&mut stream, PacketType::Reply, &reply, 4096)
                                            .await
                                            .is_err()
                                        {
                                            break;
                                        }
                                        continue;
                                    }
                                    if pt != PacketType::Normal || body.is_empty() {
                                        break;
                                    }
                                    if body[0] == TDS_TOKEN_DYNAMIC {
                                        let dyn_op = body.get(3).copied().unwrap_or(0);
                                        if dyn_op == TDS_DYN_PREPARE || dyn_op == TDS_DYN_DEALLOC {
                                            let mut reply = Vec::new();
                                            let status = if in_xact {
                                                DoneStatus::COUNT | DoneStatus::INXACT
                                            } else {
                                                DoneStatus::COUNT
                                            };
                                            push_done(&mut reply, status, 0);
                                            if write_tds_message(&mut stream, PacketType::Reply, &reply, 4096)
                                                .await
                                                .is_err()
                                            {
                                                break;
                                            }
                                            continue;
                                        }
                                        if dyn_op == TDS_DYN_EXEC {
                                            let id_len = usize::from(body.get(5).copied().unwrap_or(0));
                                            let stmt_id = String::from_utf8_lossy(
                                                body.get(6..6 + id_len).unwrap_or(&[]),
                                            )
                                            .into_owned();
                                            log.lock().unwrap().push((conn_id, format!("D:{stmt_id}")));
                                            let mut reply = Vec::new();
                                            let status = if in_xact {
                                                DoneStatus::COUNT | DoneStatus::INXACT
                                            } else {
                                                DoneStatus::COUNT
                                            };
                                            push_done(&mut reply, status, 1);
                                            if write_tds_message(&mut stream, PacketType::Reply, &reply, 4096)
                                                .await
                                                .is_err()
                                            {
                                                break;
                                            }
                                            continue;
                                        }
                                    }
                                    if body[0] != TDS_TOKEN_LANGUAGE || body.len() < 6 {
                                        break;
                                    }
                                    let sql = String::from_utf8_lossy(&body[6..]).into_owned();
                                    let trimmed = sql.trim();
                                    if trimmed.starts_with("SET CHAINED OFF") {
                                        let mut reply = Vec::new();
                                        push_done(&mut reply, DoneStatus::COUNT, 0);
                                        if write_tds_message(&mut stream, PacketType::Reply, &reply, 4096)
                                            .await
                                            .is_err()
                                        {
                                            break;
                                        }
                                        continue;
                                    }

                                    let upper = trimmed.to_ascii_uppercase();
                                    if upper == "HOLD_QUERY" {
                                        log.lock().unwrap().push((conn_id, "E:HOLD_QUERY".to_string()));
                                        continue;
                                    }
                                    if upper == "BREAK_SOCKET" {
                                        log.lock().unwrap().push((conn_id, "E:BREAK_SOCKET".to_string()));
                                        break;
                                    }
                                    if upper == "ARM_FAIL_ROLLBACK" {
                                        fail_next_rollback = true;
                                        log.lock().unwrap().push((conn_id, "E:ARM_FAIL_ROLLBACK".to_string()));
                                        let mut reply = Vec::new();
                                        let status = if in_xact {
                                            DoneStatus::COUNT | DoneStatus::INXACT
                                        } else {
                                            DoneStatus::COUNT
                                        };
                                        push_done(&mut reply, status, 0);
                                        if write_tds_message(&mut stream, PacketType::Reply, &reply, 4096)
                                            .await
                                            .is_err()
                                        {
                                            break;
                                        }
                                        continue;
                                    }

                                    let mut reply = Vec::new();
                                    if upper == "BEGIN TRANSACTION" {
                                        in_xact = true;
                                        log.lock().unwrap().push((conn_id, "Q:BEGIN".to_string()));
                                        push_done(&mut reply, DoneStatus::COUNT | DoneStatus::INXACT, 0);
                                    } else if upper == "COMMIT TRANSACTION" {
                                        in_xact = false;
                                        log.lock().unwrap().push((conn_id, "Q:COMMIT".to_string()));
                                        push_done(&mut reply, DoneStatus::COUNT, 0);
                                    } else if upper == "ROLLBACK TRANSACTION" {
                                        log.lock().unwrap().push((conn_id, "Q:ROLLBACK".to_string()));
                                        if fail_next_rollback {
                                            fail_next_rollback = false;
                                            push_eed(
                                                &mut reply,
                                                50000,
                                                16,
                                                "42000",
                                                "rollback failed leaving tx open",
                                            );
                                            push_done(
                                                &mut reply,
                                                DoneStatus::ERROR | DoneStatus::INXACT,
                                                0,
                                            );
                                        } else {
                                            in_xact = false;
                                            push_done(&mut reply, DoneStatus::COUNT, 0);
                                        }
                                    } else if let Some(sp) = trimmed.strip_prefix("SAVE TRANSACTION ") {
                                        log.lock()
                                            .unwrap()
                                            .push((conn_id, format!("Q:SAVEPOINT:{sp}")));
                                        let status = if in_xact {
                                            DoneStatus::COUNT | DoneStatus::INXACT
                                        } else {
                                            DoneStatus::COUNT
                                        };
                                        push_done(&mut reply, status, 0);
                                    } else if let Some(sp) = trimmed.strip_prefix("ROLLBACK TRANSACTION ") {
                                        log.lock()
                                            .unwrap()
                                            .push((conn_id, format!("Q:ROLLBACK_SP:{sp}")));
                                        let status = if in_xact {
                                            DoneStatus::COUNT | DoneStatus::INXACT
                                        } else {
                                            DoneStatus::COUNT
                                        };
                                        push_done(&mut reply, status, 0);
                                    } else {
                                        log.lock().unwrap().push((conn_id, format!("E:{trimmed}")));
                                        let status = if in_xact {
                                            DoneStatus::COUNT | DoneStatus::INXACT
                                        } else {
                                            DoneStatus::COUNT
                                        };
                                        push_done(&mut reply, status, 1);
                                    }

                                    if write_tds_message(&mut stream, PacketType::Reply, &reply, 4096)
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                }
                                closed_log.lock().unwrap().push(conn_id);
                            }));
                        }
                        _ = notify_srv.notified() => break,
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
            closed_conns,
            stop,
            notify,
            thread_handle: Some(thread_handle),
        }
    }
}

impl Drop for MockSybaseServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.notify.notify_waiters();
        if let Some(h) = self.thread_handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn sybase_broker_backend_pins_generations_handles_idle_rollback_and_drains_on_close() {
    let srv = MockSybaseServer::start();
    let backend = SybaseBrokerBackend::new_capsule_backend();
    let dsn = format!(
        "sybase://sa@{}:{}/master?password_encryption=disabled&query_timeout_ms=5000",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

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
        (4, DbRpcOp::Savepoint, None, Some("sp1")),
        (5, DbRpcOp::Rollback, None, Some("sp1")),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, sql, sp))
            .expect("pinned op");
        assert_eq!(decode_response_status(&resp), (0, None));
    }
    let dyn_resp = backend
        .execute(
            pool_id,
            &encode_request_frame_with_params(
                DbRpcOp::Execute,
                6,
                0,
                1,
                Some("SELECT :x"),
                &[42],
                None,
            ),
        )
        .expect("pinned dynamic exec");
    assert_eq!(decode_response_status(&dyn_resp), (0, None));
    let commit_resp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 7, 0, 1, None, None),
        )
        .expect("pinned commit");
    assert_eq!(decode_response_status(&commit_resp), (0, None));

    {
        let ev = srv.events.lock().unwrap();
        let begin_ev = ev
            .iter()
            .find(|(_, s)| s == "Q:BEGIN")
            .expect("BEGIN logged");
        let exec_ev = ev
            .iter()
            .find(|(_, s)| s == "E:INSERT INTO items VALUES (1)")
            .expect("Execute logged");
        let sp_ev = ev
            .iter()
            .find(|(_, s)| s == "Q:SAVEPOINT:sp1")
            .expect("Savepoint logged");
        let rb_sp_ev = ev
            .iter()
            .find(|(_, s)| s == "Q:ROLLBACK_SP:sp1")
            .expect("RollbackToSavepoint logged");
        let dyn_ev = ev
            .iter()
            .find(|(_, s)| s.starts_with("D:vtb_b"))
            .expect("Dynamic execute logged");
        let commit_ev = ev
            .iter()
            .find(|(_, s)| s == "Q:COMMIT")
            .expect("COMMIT logged");
        assert_eq!(exec_ev.0, begin_ev.0);
        assert_eq!(sp_ev.0, begin_ev.0);
        assert_eq!(rb_sp_ev.0, begin_ev.0);
        assert_eq!(dyn_ev.0, begin_ev.0);
        assert_eq!(commit_ev.0, begin_ev.0);
    }

    // Interleaved (slot=0, gen=1) and (slot=1, gen=1) plus unleased (0, 0) pin distinct sessions.
    let interleave_start = srv.events.lock().unwrap().len();
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 7, 0, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Begin, 8, 1, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Execute, 9, 0, 1, Some("SELECT 'slot0'"), None),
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
                    &encode_request_frame(DbRpcOp::Execute, 10, 1, 1, Some("SELECT 'slot1'"), None),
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
                        11,
                        0,
                        0,
                        Some("SELECT 'unleased'"),
                        None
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
                    &encode_request_frame(DbRpcOp::Commit, 12, 0, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Commit, 13, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );

    {
        let ev = srv.events.lock().unwrap();
        let slice = &ev[interleave_start..];
        let s0_cid = slice
            .iter()
            .find(|(_, s)| s == "E:SELECT 'slot0'")
            .expect("slot0 exec")
            .0;
        let s1_cid = slice
            .iter()
            .find(|(_, s)| s == "E:SELECT 'slot1'")
            .expect("slot1 exec")
            .0;
        let unleased_cid = slice
            .iter()
            .find(|(_, s)| s == "E:SELECT 'unleased'")
            .expect("unleased exec")
            .0;
        assert_ne!(s0_cid, s1_cid);
        assert_ne!(unleased_cid, s0_cid);
        assert_ne!(unleased_cid, s1_cid);
    }

    // Generation fencing on (slot=0, gen=2):
    let b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 20, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b2).0, 0);

    let unleased = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 21, 0, 0, Some("SELECT 42"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&unleased).0, 0);

    for (req_id, op, sql, sp) in [
        (
            22,
            DbRpcOp::Execute,
            Some("INSERT INTO bad VALUES (1)"),
            None,
        ),
        (23, DbRpcOp::Savepoint, None, Some("sp_stale")),
        (24, DbRpcOp::Commit, None, None),
        (25, DbRpcOp::Rollback, None, None),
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
            &encode_request_frame(DbRpcOp::Begin, 26, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&double_b2).0, 0);

    let reclaim_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 27, 0, 3, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&reclaim_rb), (0, None));

    {
        let ev = srv.events.lock().unwrap();
        assert!(!ev.iter().any(|(_, s)| s == "E:INSERT INTO bad VALUES (1)"));
    }

    // Higher generation Execute evicts stale leftover pinned session before running autocommit.
    let b_stale = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 28, 0, 4, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_stale).0, 0);
    let ev_before_evict = srv.events.lock().unwrap().len();
    let evicted = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 29, 0, 5, Some("SELECT 99"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&evicted).0, 0);
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            ev[ev_before_evict..].iter().any(|(_, s)| s == "Q:ROLLBACK"),
            "higher-gen Execute must roll back evicted pinned session"
        );
    }

    // close_pool drains and rolls back active pinned transactions before closing idle sessions.
    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 30, 0, 6, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_close).0, 0);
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
            ev[ev_before_close..].iter().any(|(_, s)| s == "Q:ROLLBACK"),
            "close_pool must roll back active pinned sessions before closing"
        );
    }
}

#[test]
fn sybase_broker_begin_fencing_idle_errors_concurrent_slots_and_broken_eviction() {
    let srv = MockSybaseServer::start();
    let backend = SybaseBrokerBackend::new_capsule_backend();
    let dsn = format!(
        "sybase://sa@{}:{}/master?password_encryption=disabled&query_timeout_ms=5000",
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
                .contains("stale lease generation")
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

    // Cloned backend shares pinned transaction state.
    let cloned = backend.clone();
    let clone_start = srv.events.lock().unwrap().len();
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 150, 0, 12, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        decode_response_status(
            &cloned
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        151,
                        0,
                        12,
                        Some("SELECT 'cloned'"),
                        None
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    assert_eq!(
        decode_response_status(
            &cloned
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 152, 0, 12, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    {
        let ev = srv.events.lock().unwrap();
        let slice = &ev[clone_start..];
        let b_cid = slice.iter().find(|(_, s)| s == "Q:BEGIN").unwrap().0;
        let e_cid = slice
            .iter()
            .find(|(_, s)| s == "E:SELECT 'cloned'")
            .unwrap()
            .0;
        let c_cid = slice.iter().find(|(_, s)| s == "Q:COMMIT").unwrap().0;
        assert_eq!(b_cid, e_cid);
        assert_eq!(b_cid, c_cid);
    }

    // Barrier-synchronized concurrent transactions on distinct lease slots pin distinct sessions.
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
            "concurrent slots must pin distinct Sybase TDS sessions"
        );
    }

    // Barrier-synchronized same-slot Begin race between gen=10 and gen=11 settles high-water gen=11.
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

    // Failed rollback leaving in_transaction=true evicts and closes the session instead of returning to idle.
    let rb_fail_start = srv.events.lock().unwrap().len();
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 400, 4, 1, None, None),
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
                        401,
                        4,
                        1,
                        Some("ARM_FAIL_ROLLBACK"),
                        None,
                    ),
                )
                .unwrap()
        ),
        (0, None)
    );
    let failed_rb_cid = {
        let ev = srv.events.lock().unwrap();
        ev[rb_fail_start..]
            .iter()
            .find(|(_, s)| s == "E:ARM_FAIL_ROLLBACK")
            .unwrap()
            .0
    };
    let rb_err = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 402, 4, 1, None, None),
        )
        .unwrap();
    assert_ne!(decode_response_status(&rb_err).0, 0);

    // Broken session during pinned transaction is evicted and closed on Commit instead of returned to idle.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 410, 5, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    let break_resp = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 411, 5, 1, Some("BREAK_SOCKET"), None),
        )
        .unwrap();
    assert_ne!(decode_response_status(&break_resp).0, 0);
    let broken_cid = {
        let ev = srv.events.lock().unwrap();
        ev.iter().find(|(_, s)| s == "E:BREAK_SOCKET").unwrap().0
    };
    let broken_commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 412, 5, 1, None, None),
        )
        .unwrap();
    assert_ne!(decode_response_status(&broken_commit).0, 0);

    // Verify neither the failed-rollback session nor the broken session is reused in subsequent executes.
    let post_evict_start = srv.events.lock().unwrap().len();
    for i in 0..4u64 {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    420 + i,
                    0,
                    0,
                    Some("SELECT 'healthy'"),
                    None,
                ),
            )
            .unwrap();
        assert_eq!(decode_response_status(&resp), (0, None));
    }
    {
        let ev = srv.events.lock().unwrap();
        let used_cids: HashSet<usize> = ev[post_evict_start..]
            .iter()
            .filter(|(_, s)| s == "E:SELECT 'healthy'")
            .map(|(cid, _)| *cid)
            .collect();
        assert!(!used_cids.contains(&failed_rb_cid));
        assert!(!used_cids.contains(&broken_cid));
    }

    backend.close_pool(pool_id);
    let closed = srv.closed_conns.lock().unwrap();
    assert!(closed.contains(&failed_rb_cid));
    assert!(closed.contains(&broken_cid));
}

#[test]
fn sybase_broker_cancel_is_per_lease_isolated_and_fences_stale_generations() {
    let srv = MockSybaseServer::start();
    let backend = SybaseBrokerBackend::new_capsule_backend();
    let dsn = format!(
        "sybase://sa@{}:{}/master?password_encryption=disabled&query_timeout_ms=5000",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

    // Pin two concurrent slots on distinct sessions.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 1, 0, 1, None, None),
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

    let (cid0, cid1) = {
        let ev = srv.events.lock().unwrap();
        let begins: Vec<usize> = ev
            .iter()
            .filter(|(_, s)| s == "Q:BEGIN")
            .map(|(cid, _)| *cid)
            .collect();
        assert_eq!(begins.len(), 2);
        assert_ne!(begins[0], begins[1]);
        (begins[0], begins[1])
    };

    // Start a blocking HOLD_QUERY on (slot=0, gen=1).
    let backend_bg = backend.clone();
    let hold_thread = thread::spawn(move || {
        backend_bg
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, 3, 0, 1, Some("HOLD_QUERY"), None),
            )
            .unwrap()
    });

    // Wait until HOLD_QUERY reaches the mock server.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !srv
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|(_, s)| s == "E:HOLD_QUERY")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for HOLD_QUERY"
        );
        thread::sleep(Duration::from_millis(10));
    }

    // Cancel slot 0, gen 1.
    let cancel0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 4, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel0), (0, None));

    // Immediately run a query on slot 1 (calls write_request -> cancel.clear() on slot 1's
    // private cancel state); must succeed and NOT affect slot 0's cancellation.
    let slot1_exec = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                5,
                1,
                1,
                Some("SELECT 'slot1_alive'"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&slot1_exec), (0, None));

    // Slot 0's held query must finish as cancelled.
    let hold_resp = hold_thread.join().expect("hold thread");
    let (h_st, h_msg) = decode_response_status(&hold_resp);
    assert_ne!(h_st, 0);
    assert!(h_msg.unwrap_or_default().contains("cancelled"));

    // Slot 1 must still be able to commit cleanly on its original connection with zero ATTN.
    let slot1_commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 6, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&slot1_commit), (0, None));

    {
        let ev = srv.events.lock().unwrap();
        let attn_cids: Vec<usize> = ev
            .iter()
            .filter(|(_, s)| s == "ATTN")
            .map(|(cid, _)| *cid)
            .collect();
        assert_eq!(
            attn_cids,
            vec![cid0],
            "Cancel(slot=0) must send ATTN only to slot 0's connection"
        );
        let slot1_exec_cid = ev
            .iter()
            .find(|(_, s)| s == "E:SELECT 'slot1_alive'")
            .expect("slot1_alive logged")
            .0;
        assert_eq!(slot1_exec_cid, cid1);
    }

    // Advance slot 0 to gen=2; stale Cancel(slot=0, gen=1) must be rejected.
    let b0_g2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 7, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b0_g2), (0, None));

    let stale_cancel = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 8, 0, 1, None, None),
        )
        .unwrap();
    let (sc_st, sc_msg) = decode_response_status(&stale_cancel);
    assert_ne!(sc_st, 0);
    assert!(
        sc_msg
            .unwrap_or_default()
            .contains("stale lease generation")
    );

    backend.close_pool(pool_id);
}

#[test]
fn sybase_broker_rejects_invalid_savepoint_before_evicting_active_pin() {
    let srv = MockSybaseServer::start();
    let backend = SybaseBrokerBackend::new_capsule_backend();
    let dsn = format!(
        "sybase://sa@{}:{}/master?password_encryption=disabled&query_timeout_ms=5000",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 2).expect("open pool");

    // Pin slot=0, gen=1.
    let b1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 1, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b1), (0, None));

    let ev_before_invalid = srv.events.lock().unwrap().len();

    // Malformed savepoint names with a higher generation MUST be rejected before touching
    // the pinned slot state (must not evict gen=1 or bump high_water_gen).
    for (req_id, op, bad_sp) in [
        (2, DbRpcOp::Savepoint, "bad; DROP TABLE x"),
        (3, DbRpcOp::Rollback, "bad; DROP TABLE x"),
        (4, DbRpcOp::Savepoint, ""),
        (5, DbRpcOp::Rollback, "1invalid"),
    ] {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(op, req_id, 0, 2, None, Some(bad_sp)),
            )
            .unwrap();
        let (st, msg) = decode_response_status(&resp);
        assert_ne!(st, 0);
        assert!(
            msg.unwrap_or_default().contains("savepoint name"),
            "expected savepoint validation error for {op:?}({bad_sp:?})"
        );
    }

    // No server-side ROLLBACK should have occurred.
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            !ev[ev_before_invalid..]
                .iter()
                .any(|(_, s)| s == "Q:ROLLBACK"),
            "invalid savepoint frame must not evict active pinned transaction"
        );
    }

    // Original gen=1 pin must still be active and commit cleanly on the same connection.
    let exec1 = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                6,
                0,
                1,
                Some("SELECT 'still_pinned'"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&exec1), (0, None));

    let commit1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 7, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&commit1), (0, None));

    {
        let ev = srv.events.lock().unwrap();
        let begin_cid = ev.iter().find(|(_, s)| s == "Q:BEGIN").unwrap().0;
        let exec_cid = ev
            .iter()
            .find(|(_, s)| s == "E:SELECT 'still_pinned'")
            .unwrap()
            .0;
        let commit_cid = ev.iter().find(|(_, s)| s == "Q:COMMIT").unwrap().0;
        assert_eq!(exec_cid, begin_cid);
        assert_eq!(commit_cid, begin_cid);
    }

    backend.close_pool(pool_id);
}
