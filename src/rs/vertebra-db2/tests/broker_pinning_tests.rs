use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use _db2::broker::Db2BrokerBackend;
use justybase_db2::network::{codepoint as cp, ddm, dss};
use tokio::io::AsyncWriteExt;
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

async fn drda_read_chain(socket: &mut tokio::net::TcpStream) -> Vec<dss::DssPacket> {
    let mut out = Vec::new();
    loop {
        let Ok(pkt) = dss::read_dss(socket).await else {
            return out;
        };
        let chained = pkt.header.chained;
        out.push(pkt);
        if !chained {
            return out;
        }
    }
}

async fn drda_send(
    socket: &mut tokio::net::TcpStream,
    codepoint: cp::CodePoint,
    payload: &[u8],
    chained: bool,
) -> bool {
    let obj = ddm::pack_ddm_object(codepoint, payload);
    let bytes = dss::encode_reply_dss(&obj, chained, 1);
    socket.write_all(&bytes).await.is_ok()
}

fn sql_card(code: i32, state: &str) -> [u8; 54] {
    let mut out = [0u8; 54];
    out[1..5].copy_from_slice(&code.to_le_bytes());
    out[5..10].copy_from_slice(state.as_bytes());
    out
}

fn extract_sqlstt(chain: &[dss::DssPacket]) -> Option<String> {
    for pkt in chain {
        if pkt.codepoint == cp::SQLSTT && pkt.payload.len() >= 5 && pkt.payload[0] == 0 {
            let len = u32::from_be_bytes(pkt.payload[1..5].try_into().ok()?) as usize;
            let end = 5usize.checked_add(len)?;
            if end <= pkt.payload.len() {
                return Some(String::from_utf8_lossy(&pkt.payload[5..end]).into_owned());
            }
        }
    }
    None
}

struct MockDrdaServer {
    addr: SocketAddr,
    events: Arc<Mutex<Vec<(usize, String)>>>,
    hold_entered: Arc<Notify>,
    hold_release: Arc<Notify>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    thread_handle: Option<thread::JoinHandle<()>>,
}

impl MockDrdaServer {
    fn start() -> Self {
        let events = Arc::new(Mutex::new(Vec::new()));
        let hold_entered = Arc::new(Notify::new());
        let hold_release = Arc::new(Notify::new());
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let (tx, rx) = std::sync::mpsc::channel();

        let events_srv = Arc::clone(&events);
        let hold_entered_srv = Arc::clone(&hold_entered);
        let hold_release_srv = Arc::clone(&hold_release);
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
                            let hold_in = Arc::clone(&hold_entered_srv);
                            let hold_out = Arc::clone(&hold_release_srv);
                            tasks.push(tokio::spawn(async move {
                                if drda_read_chain(&mut stream).await.is_empty() {
                                    return;
                                }
                                if !drda_send(&mut stream, cp::ACCSECRD, &ddm::pack_u16(cp::SECMEC, 3), false).await {
                                    return;
                                }
                                if drda_read_chain(&mut stream).await.is_empty() {
                                    return;
                                }
                                if !drda_send(&mut stream, cp::SECCHKRM, &ddm::pack_bytes(cp::SECCHKCD, &[0]), true).await {
                                    return;
                                }
                                if !drda_send(&mut stream, cp::ACCRDBRM, &[], false).await {
                                    return;
                                }

                                let mut fail_next_commit = false;
                                let mut fail_next_rollback = false;

                                loop {
                                    let chain = drda_read_chain(&mut stream).await;
                                    if chain.is_empty() {
                                        break;
                                    }
                                    if chain.iter().any(|p| p.codepoint == cp::OPNQRY) {
                                        let sql = extract_sqlstt(&chain).unwrap_or_default();
                                        log.lock().unwrap().push((conn_id, format!("Q:{sql}")));
                                        if !drda_send(&mut stream, cp::QRYDSC, &[6, 0x76, 0xd0, 0x02, 0x80, 1], true).await {
                                            break;
                                        }
                                        if !drda_send(&mut stream, cp::OPNQRYRM, &ddm::pack_bytes(cp::QRYINSID, &1u64.to_be_bytes()), false).await {
                                            break;
                                        }
                                    } else if chain.iter().any(|p| p.codepoint == cp::CNTQRY) {
                                        if !drda_send(&mut stream, cp::ENDQRYRM, &[], false).await {
                                            break;
                                        }
                                    } else if chain.iter().any(|p| p.codepoint == cp::CLSQRY) {
                                        if !drda_send(&mut stream, cp::SQLCARD, &sql_card(0, "00000"), false).await {
                                            break;
                                        }
                                    } else if chain.iter().any(|p| p.codepoint == cp::RDBCMM) {
                                        log.lock().unwrap().push((conn_id, "COMMIT".to_string()));
                                        if fail_next_commit {
                                            fail_next_commit = false;
                                            if !drda_send(&mut stream, cp::SQLCARD, &sql_card(-911, "40001"), false).await {
                                                break;
                                            }
                                            continue;
                                        }
                                        if !drda_send(&mut stream, cp::ENDUOWRM, &[], true).await {
                                            break;
                                        }
                                        if !drda_send(&mut stream, cp::SQLCARD, &sql_card(0, "00000"), false).await {
                                            break;
                                        }
                                    } else if chain.iter().any(|p| p.codepoint == cp::RDBRLLBCK) {
                                        log.lock().unwrap().push((conn_id, "ROLLBACK".to_string()));
                                        if fail_next_rollback {
                                            fail_next_rollback = false;
                                            if !drda_send(&mut stream, cp::SQLCARD, &sql_card(-911, "40001"), false).await {
                                                break;
                                            }
                                            continue;
                                        }
                                        if !drda_send(&mut stream, cp::ENDUOWRM, &[], true).await {
                                            break;
                                        }
                                        if !drda_send(&mut stream, cp::SQLCARD, &sql_card(0, "00000"), false).await {
                                            break;
                                        }
                                    } else if chain.iter().any(|p| p.codepoint == cp::EXCSQLIMM) {
                                        let sql = extract_sqlstt(&chain).unwrap_or_default();
                                        let trimmed = sql.trim();
                                        if trimmed.eq_ignore_ascii_case("ARM_FAIL_COMMIT") {
                                            fail_next_commit = true;
                                        } else if trimmed.eq_ignore_ascii_case("ARM_FAIL_ROLLBACK") {
                                            fail_next_rollback = true;
                                        } else if trimmed.eq_ignore_ascii_case("HOLD_QUERY") {
                                            log.lock().unwrap().push((conn_id, "E:HOLD_QUERY".to_string()));
                                            hold_in.notify_waiters();
                                            let _ = tokio::time::timeout(
                                                std::time::Duration::from_secs(5),
                                                hold_out.notified(),
                                            )
                                            .await;
                                        }
                                        log.lock().unwrap().push((conn_id, format!("E:{sql}")));
                                        if !drda_send(&mut stream, cp::SQLCARD, &sql_card(0, "00000"), false).await {
                                            break;
                                        }
                                    } else if !drda_send(&mut stream, cp::SQLCARD, &sql_card(0, "00000"), false).await {
                                        break;
                                    }
                                }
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
            hold_entered,
            hold_release,
            stop,
            notify,
            thread_handle: Some(thread_handle),
        }
    }
}

impl Drop for MockDrdaServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.notify.notify_waiters();
        if let Some(h) = self.thread_handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn db2_broker_backend_pins_generations_handles_idle_rollback_and_drains_on_close() {
    let srv = MockDrdaServer::start();
    let backend = Db2BrokerBackend::new_capsule_backend();
    let backend_clone = backend.clone();
    let dsn = format!(
        "db2://db2inst1:password@{}:{}/TESTDB",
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
        (4, DbRpcOp::Savepoint, None, Some("sp1")),
        (5, DbRpcOp::Rollback, None, Some("sp1")),
        (6, DbRpcOp::Commit, None, None),
    ] {
        let target_backend = if req_id % 2 == 0 {
            &backend
        } else {
            &backend_clone
        };
        let resp = target_backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, sql, sp))
            .expect("pinned op");
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    let pin_conn_id = {
        let ev = srv.events.lock().unwrap();
        let exec_ev = ev
            .iter()
            .find(|(_, s)| s == "E:INSERT INTO items VALUES (1)")
            .expect("Execute logged");
        let sp_ev = ev
            .iter()
            .find(|(_, s)| s == "E:SAVEPOINT sp1 ON ROLLBACK RETAIN CURSORS")
            .expect("Savepoint logged");
        let rb_sp_ev = ev
            .iter()
            .find(|(_, s)| s == "E:ROLLBACK TO SAVEPOINT sp1")
            .expect("Rollback to savepoint logged");
        let commit_ev = ev
            .iter()
            .find(|(_, s)| s == "COMMIT")
            .expect("COMMIT logged");
        assert_eq!(sp_ev.0, exec_ev.0);
        assert_eq!(rb_sp_ev.0, exec_ev.0);
        assert_eq!(commit_ev.0, exec_ev.0);
        exec_ev.0
    };
    assert!(pin_conn_id >= 1);

    let b2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 10, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b2).0, 0);

    let pin_gen2 = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                1001,
                0,
                2,
                Some("INSERT INTO good VALUES (2)"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&pin_gen2).0, 0);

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
        let (gen2_idx, gen2_cid) = ev
            .iter()
            .enumerate()
            .find(|(_, (_, s))| s == "E:INSERT INTO good VALUES (2)")
            .map(|(idx, (cid, _))| (idx, *cid))
            .expect("gen2 INSERT logged");
        let (unleased_idx, unleased_cid) = ev
            .iter()
            .enumerate()
            .find(|(_, (_, s))| s == "Q:SELECT 42")
            .map(|(idx, (cid, _))| (idx, *cid))
            .expect("unleased SELECT 42 logged");
        assert!(gen2_idx < unleased_idx);
        assert_ne!(unleased_cid, gen2_cid);
        assert!(!ev.iter().any(|(_, s)| s == "E:INSERT INTO bad VALUES (1)"));
        let rb_count = ev.iter().filter(|(_, s)| s == "ROLLBACK").count();
        assert!(
            rb_count >= 2,
            "expected server-side ROLLBACK from double-Begin and bumped-gen reclaim"
        );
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
        assert!(ev[ev_before_evict..].iter().any(|(_, s)| s == "ROLLBACK"));
        assert!(
            ev[ev_before_evict..]
                .iter()
                .any(|(_, s)| s == "Q:SELECT 99")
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
            ev[ev_before_close..].iter().any(|(_, s)| s == "ROLLBACK"),
            "close_pool must roll back active pinned transaction"
        );
    }
}

#[test]
fn db2_broker_begin_fencing_idle_errors_and_concurrent_slots() {
    let srv = MockDrdaServer::start();
    let backend = Db2BrokerBackend::new_capsule_backend();
    let dsn = format!(
        "db2://db2inst1:password@{}:{}/TESTDB",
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
                ev[ev_before..].iter().any(|(_, s)| s == "ROLLBACK"),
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
                            Some("SELECT 1 FROM SYSIBM.SYSDUMMY1"),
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
            .filter(|(_, s)| s == "Q:SELECT 1 FROM SYSIBM.SYSDUMMY1")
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
fn db2_broker_discards_dirty_conn_on_failed_commit_and_rollback() {
    let srv = MockDrdaServer::start();
    let backend = Db2BrokerBackend::new_capsule_backend();
    let dsn = format!(
        "db2://db2inst1:password@{}:{}/TESTDB",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 1).expect("open pool");

    // 1. Failed COMMIT must mark the connection broken so it is discarded, not reused.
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
    assert_ne!(decode_response_status(&failed_commit).0, 0);

    let after_commit = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                4,
                0,
                0,
                Some("SELECT 101 FROM SYSIBM.SYSDUMMY1"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&after_commit), (0, None));

    // 2. Failed ROLLBACK must also mark the connection broken so it is discarded, not reused.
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
    assert_ne!(decode_response_status(&failed_rb).0, 0);

    let after_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                8,
                0,
                0,
                Some("SELECT 102 FROM SYSIBM.SYSDUMMY1"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&after_rb), (0, None));

    {
        let ev = srv.events.lock().unwrap();
        let dirty_commit_cid = ev
            .iter()
            .find(|(_, s)| s == "E:ARM_FAIL_COMMIT")
            .expect("ARM_FAIL_COMMIT logged")
            .0;
        let clean_commit_cid = ev
            .iter()
            .find(|(_, s)| s == "Q:SELECT 101 FROM SYSIBM.SYSDUMMY1")
            .expect("SELECT 101 logged")
            .0;
        assert_ne!(
            dirty_commit_cid, clean_commit_cid,
            "failed COMMIT connection must be discarded, not reused"
        );

        let dirty_rb_cid = ev
            .iter()
            .find(|(_, s)| s == "E:ARM_FAIL_ROLLBACK")
            .expect("ARM_FAIL_ROLLBACK logged")
            .0;
        let clean_rb_cid = ev
            .iter()
            .find(|(_, s)| s == "Q:SELECT 102 FROM SYSIBM.SYSDUMMY1")
            .expect("SELECT 102 logged")
            .0;
        assert_ne!(
            dirty_rb_cid, clean_rb_cid,
            "failed ROLLBACK connection must be discarded, not reused"
        );
    }

    backend.close_pool(pool_id);
}

#[test]
fn db2_broker_cancel_is_per_lease_scoped_and_fences_stale_generations() {
    let srv = MockDrdaServer::start();
    let backend = Db2BrokerBackend::new_capsule_backend();
    let dsn = format!(
        "db2://db2inst1:password@{}:{}/TESTDB",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");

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

    // Hold an active statement on (slot=0, gen=1) in a background thread.
    let backend_bg = backend.clone();
    let hold_thread = thread::spawn(move || {
        backend_bg
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, 3, 0, 1, Some("HOLD_QUERY"), None),
            )
            .unwrap()
    });

    // Wait until the mock server has entered HOLD_QUERY.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while !srv
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|(_, s)| s == "E:HOLD_QUERY")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for HOLD_QUERY on mock DRDA server"
        );
        thread::sleep(std::time::Duration::from_millis(10));
    }

    // Cancel on slot=1, gen=1 must NOT hit slot=0's active handle (returns ok no-op).
    let cancel_other_slot = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 4, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel_other_slot), (0, None));

    // Unleased Cancel (gen=0) must NOT hit slot=0's active pinned handle (returns ok no-op).
    let cancel_unleased = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 5, 0, 0, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel_unleased), (0, None));

    // Cancel on slot=0, gen=1 targets slot=0's active handle (mock server has no interrupt token,
    // so interrupt() returns Db2Error::not_supported).
    let cancel_slot0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 6, 0, 1, None, None),
        )
        .unwrap();
    let (c0_st, c0_msg) = decode_response_status(&cancel_slot0);
    assert_ne!(c0_st, 0);
    assert!(
        c0_msg
            .unwrap_or_default()
            .contains("did not provide an RDB interrupt token")
    );

    // Release the held query and finish slot 0 gen 1.
    srv.hold_release.notify_waiters();
    let hold_resp = hold_thread.join().expect("hold thread");
    assert_eq!(decode_response_status(&hold_resp), (0, None));

    let c0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 7, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&c0), (0, None));

    // Advance slot 0 to gen=2; stale Cancel(slot=0, gen=1) must be rejected.
    let b0_g2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 8, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b0_g2), (0, None));

    let stale_cancel = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 9, 0, 1, None, None),
        )
        .unwrap();
    let (sc_st, sc_msg) = decode_response_status(&stale_cancel);
    assert_ne!(sc_st, 0);
    assert!(
        sc_msg
            .unwrap_or_default()
            .contains("stale lease generation")
    );

    let _ = srv.hold_entered;
    backend.close_pool(pool_id);
}

#[test]
fn db2_broker_live_conformance_pinned_transaction_atomicity() {
    let Ok(dsn) = std::env::var("VERTEBRA_CONFORMANCE_DB2_DSN") else {
        return;
    };
    if dsn.trim().is_empty() {
        return;
    }
    let backend = Db2BrokerBackend::new_capsule_backend();
    let pool_id = backend.open_pool(&dsn, 2).expect("open live Db2 pool");

    let setup = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                400,
                0,
                0,
                Some("CREATE TABLE vtb_pin_test (id INT NOT NULL)"),
                None,
            ),
        )
        .expect("create table");
    let _ = setup;

    let clean = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                401,
                0,
                0,
                Some("DELETE FROM vtb_pin_test"),
                None,
            ),
        )
        .expect("clean table");
    assert_eq!(decode_response_status(&clean), (0, None));

    let begin_ok = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 402, 0, 1, None, None),
        )
        .expect("begin");
    assert_eq!(decode_response_status(&begin_ok), (0, None));

    let ins = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                403,
                0,
                1,
                Some("INSERT INTO vtb_pin_test VALUES (7)"),
                None,
            ),
        )
        .expect("insert");
    assert_eq!(decode_response_status(&ins), (0, None));

    let rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 404, 0, 1, None, None),
        )
        .expect("rollback");
    assert_eq!(decode_response_status(&rb), (0, None));

    backend.close_pool(pool_id);
}
