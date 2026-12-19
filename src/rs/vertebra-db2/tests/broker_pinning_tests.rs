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
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, assert_broker_concurrent_slot_pinning_and_begin_race,
    assert_broker_higher_gen_eviction_contract, assert_broker_tx_pinning_contract,
    assert_broker_v2_wire_contract, decode_response_status, encode_request_frame,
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

    // Higher-gen eviction issues server-side ROLLBACK.
    let ev_before_evict = srv.events.lock().unwrap().len();
    assert_broker_higher_gen_eviction_contract(&backend, pool_id, 0, 6, &opts);
    {
        let ev = srv.events.lock().unwrap();
        assert!(
            ev[ev_before_evict..].iter().any(|(_, s)| s == "ROLLBACK"),
            "expected server-side ROLLBACK during higher-gen eviction"
        );
    }

    // Barrier-synchronized concurrent slots pin distinct DRDA connections + Begin race.
    let conc_ev_start = srv.events.lock().unwrap().len();
    assert_broker_concurrent_slot_pinning_and_begin_race(&backend, pool_id, 2, 3, 4, &opts);
    {
        let ev = srv.events.lock().unwrap();
        let distinct_cids: BTreeMap<usize, usize> = ev[conc_ev_start..]
            .iter()
            .filter(|(_, s)| s == "Q:SELECT 1 FROM SYSIBM.SYSDUMMY1")
            .fold(BTreeMap::new(), |mut acc, (cid, _)| {
                *acc.entry(*cid).or_insert(0) += 1;
                acc
            });
        assert!(
            distinct_cids.len() >= 2,
            "concurrent slots must pin distinct backend connections"
        );
    }

    // close_pool drains and rolls back active pinned transaction.
    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 300, 5, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_close), (0, None));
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

    let backend_bg = backend.clone();
    let hold_thread = thread::spawn(move || {
        backend_bg
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, 3, 0, 1, Some("HOLD_QUERY"), None),
            )
            .unwrap()
    });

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

    let cancel_other_slot = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 4, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel_other_slot), (0, None));

    let cancel_unleased = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 5, 0, 0, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel_unleased), (0, None));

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

    let _setup = backend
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
