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
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, assert_broker_concurrent_slot_pinning_and_begin_race,
    assert_broker_higher_gen_eviction_contract, assert_broker_tx_pinning_contract,
    assert_broker_v2_wire_contract, decode_response, decode_response_status, encode_request_frame,
};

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
fn sybase_broker_v2_wire_and_tx_pinning_contract() {
    let srv = MockSybaseServer::start();
    let backend = SybaseBrokerBackend::new_capsule_backend();
    let dsn = format!(
        "sybase://sa@{}:{}/master?password_encryption=disabled&query_timeout_ms=5000",
        srv.addr.ip(),
        srv.addr.port()
    );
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
        (103, DbRpcOp::Savepoint, None, Some("sp_syb")),
        (104, DbRpcOp::RollbackToSavepoint, None, Some("sp_syb")),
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
                &encode_request_frame(DbRpcOp::ReleaseSavepoint, 105, 1, 1, None, Some("sp_syb")),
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
            .find(|(_, s)| s == "Q:BEGIN")
            .expect("BEGIN logged");
        let sp_ev = slice
            .iter()
            .find(|(_, s)| s == "Q:SAVEPOINT:sp_syb")
            .expect("SAVEPOINT logged");
        let rb_ev = slice
            .iter()
            .find(|(_, s)| s == "Q:ROLLBACK_SP:sp_syb")
            .expect("ROLLBACK_SP logged");
        let commit_ev = slice
            .iter()
            .find(|(_, s)| s == "Q:COMMIT")
            .expect("COMMIT logged");
        assert_eq!(sp_ev.0, begin_ev.0);
        assert_eq!(rb_ev.0, begin_ev.0);
        assert_eq!(commit_ev.0, begin_ev.0);
    }

    // Higher-gen Execute evicts stale leftover pinned session before running autocommit.
    let b_stale = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 128, 7, 4, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_stale).0, 0);
    let ev_before_evict = srv.events.lock().unwrap().len();
    let evicted = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 129, 7, 5, Some("SELECT 99"), None),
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
            &encode_request_frame(DbRpcOp::Begin, 130, 8, 1, None, None),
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
    let opts = BrokerContractOptions {
        supports_named_params: false,
        supports_savepoints: true,
        supports_release_savepoint: false,
        probe_sql: "SELECT 1",
    };

    let ev_before_evict = srv.events.lock().unwrap().len();
    assert_broker_higher_gen_eviction_contract(&backend, pool_id, 0, 6, &opts);
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            ev[ev_before_evict..].iter().any(|(_, s)| s == "Q:ROLLBACK"),
            "expected server-side Q:ROLLBACK during higher-gen eviction"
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
                        None,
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

    // Barrier-synchronized concurrent slots pin distinct TDS sessions + same-slot Begin race.
    let conc_ev_start = srv.events.lock().unwrap().len();
    assert_broker_concurrent_slot_pinning_and_begin_race(&backend, pool_id, 1, 2, 3, &opts);
    {
        let ev = srv.events.lock().unwrap();
        let distinct_cids: BTreeMap<usize, usize> = ev[conc_ev_start..]
            .iter()
            .filter(|(_, s)| s == "Q:BEGIN")
            .fold(BTreeMap::new(), |mut acc, (cid, _)| {
                *acc.entry(*cid).or_insert(0) += 1;
                acc
            });
        assert!(
            distinct_cids.len() >= 2,
            "concurrent slots must pin distinct Sybase TDS sessions"
        );
    }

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

    let backend_bg = backend.clone();
    let hold_thread = thread::spawn(move || {
        backend_bg
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, 3, 0, 1, Some("HOLD_QUERY"), None),
            )
            .unwrap()
    });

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

    let cancel0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 4, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel0), (0, None));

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

    let hold_resp = hold_thread.join().expect("hold thread");
    let (h_st, h_msg) = decode_response_status(&hold_resp);
    assert_ne!(h_st, 0);
    assert!(h_msg.unwrap_or_default().contains("cancelled"));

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

    let b1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 1, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b1), (0, None));

    let ev_before_invalid = srv.events.lock().unwrap().len();

    for (req_id, op, bad_sp) in [
        (2, DbRpcOp::Savepoint, "bad; DROP TABLE x"),
        (3, DbRpcOp::RollbackToSavepoint, "bad; DROP TABLE x"),
        (4, DbRpcOp::Savepoint, ""),
        (5, DbRpcOp::RollbackToSavepoint, "1invalid"),
    ] {
        let resp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(op, req_id, 0, 2, None, Some(bad_sp)),
                )
                .unwrap(),
        );
        assert_eq!(resp.status, 1);
        assert_eq!(resp.err_class.as_deref(), Some("ProgrammingError"));
        assert!(
            resp.err_msg
                .as_deref()
                .unwrap_or("")
                .contains("savepoint name"),
            "expected savepoint validation error for {op:?}({bad_sp:?})"
        );
    }

    {
        let ev = srv.events.lock().unwrap();
        assert!(
            !ev[ev_before_invalid..]
                .iter()
                .any(|(_, s)| s == "Q:ROLLBACK"),
            "invalid savepoint frame must not evict active pinned transaction"
        );
    }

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
