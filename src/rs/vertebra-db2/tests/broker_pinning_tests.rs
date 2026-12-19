use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use _db2::broker::Db2BrokerBackend;
use justybase_db2::network::{codepoint as cp, ddm, dss};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, assert_broker_tx_pinning_contract, assert_broker_v2_wire_contract,
    decode_response_status, encode_request_frame,
};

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
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    thread_handle: Option<thread::JoinHandle<()>>,
}

impl MockDrdaServer {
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
                                        if !drda_send(&mut stream, cp::ENDUOWRM, &[], true).await {
                                            break;
                                        }
                                        if !drda_send(&mut stream, cp::SQLCARD, &sql_card(0, "00000"), false).await {
                                            break;
                                        }
                                    } else if chain.iter().any(|p| p.codepoint == cp::RDBRLLBCK) {
                                        log.lock().unwrap().push((conn_id, "ROLLBACK".to_string()));
                                        if !drda_send(&mut stream, cp::ENDUOWRM, &[], true).await {
                                            break;
                                        }
                                        if !drda_send(&mut stream, cp::SQLCARD, &sql_card(0, "00000"), false).await {
                                            break;
                                        }
                                    } else if chain.iter().any(|p| p.codepoint == cp::EXCSQLIMM) {
                                        let sql = extract_sqlstt(&chain).unwrap_or_default();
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
fn db2_broker_v2_wire_and_tx_pinning_contract() {
    let srv = MockDrdaServer::start();
    let backend = Db2BrokerBackend::new_capsule_backend();
    let dsn = format!(
        "db2://db2inst1:password@{}:{}/TESTDB",
        srv.addr.ip(),
        srv.addr.port()
    );
    let pool_id = backend.open_pool(&dsn, 4).expect("open pool");
    let opts = BrokerContractOptions {
        supports_named_params: false,
        supports_savepoints: true,
        supports_release_savepoint: true,
        probe_sql: "SELECT 1 FROM SYSIBM.SYSDUMMY1",
    };

    assert_broker_v2_wire_contract(&backend, pool_id, &opts);
    assert_broker_tx_pinning_contract(&backend, pool_id, &opts);

    // Verify server-side session pinning across SAVEPOINT -> ROLLBACK TO SAVEPOINT -> RELEASE SAVEPOINT -> COMMIT.
    let ev_start = srv.events.lock().unwrap().len();
    for (req_id, op, sql, sp) in [
        (101, DbRpcOp::Begin, None, None),
        (
            102,
            DbRpcOp::Execute,
            Some("INSERT INTO items VALUES (1)"),
            None,
        ),
        (103, DbRpcOp::Savepoint, None, Some("sp_db2")),
        (104, DbRpcOp::RollbackToSavepoint, None, Some("sp_db2")),
        (105, DbRpcOp::ReleaseSavepoint, None, Some("sp_db2")),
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
        let exec_ev = slice
            .iter()
            .find(|(_, s)| s == "E:INSERT INTO items VALUES (1)")
            .expect("Execute logged");
        let sp_ev = slice
            .iter()
            .find(|(_, s)| s.starts_with("E:SAVEPOINT sp_db2"))
            .expect("SAVEPOINT logged");
        let rb_ev = slice
            .iter()
            .find(|(_, s)| s == "E:ROLLBACK TO SAVEPOINT sp_db2")
            .expect("ROLLBACK TO SAVEPOINT logged");
        let rel_ev = slice
            .iter()
            .find(|(_, s)| s == "E:RELEASE SAVEPOINT sp_db2")
            .expect("RELEASE SAVEPOINT logged");
        let commit_ev = slice
            .iter()
            .find(|(_, s)| s == "COMMIT")
            .expect("COMMIT logged");
        assert_eq!(sp_ev.0, exec_ev.0);
        assert_eq!(rb_ev.0, exec_ev.0);
        assert_eq!(rel_ev.0, exec_ev.0);
        assert_eq!(commit_ev.0, exec_ev.0);
    }

    backend.close_pool(pool_id);
}
