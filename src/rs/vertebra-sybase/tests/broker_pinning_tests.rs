use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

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
    BrokerContractOptions, assert_broker_tx_pinning_contract, assert_broker_v2_wire_contract,
    decode_response, decode_response_status, encode_request_frame,
};

fn push_done(buf: &mut Vec<u8>, status: u16, count: i32) {
    buf.push(0xFD);
    buf.extend_from_slice(&status.to_le_bytes());
    buf.extend_from_slice(&0_u16.to_le_bytes());
    buf.extend_from_slice(&count.to_le_bytes());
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
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    thread_handle: Option<thread::JoinHandle<()>>,
}

impl MockSybaseServer {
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
                                        in_xact = false;
                                        log.lock().unwrap().push((conn_id, "Q:ROLLBACK".to_string()));
                                        push_done(&mut reply, DoneStatus::COUNT, 0);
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

    backend.close_pool(pool_id);
}
