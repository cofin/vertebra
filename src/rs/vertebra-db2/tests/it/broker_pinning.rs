use std::thread;
use std::time::{Duration, Instant};

use _db2::broker::Db2BrokerBackend;
use tokio::io::AsyncWriteExt;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_test_support::broker::{
    BrokerContractOptions, BrokerPinningFixture, FaultInjectableFixture, decode_response_status,
    encode_request_frame,
};
use vertebra_test_support::broker_pinning_suite;
use vertebra_test_support::loopback::{LoopbackContext, LoopbackServer};
use vertebra_test_support::wire::drda::{
    CP_ACCRDBRM, CP_ACCSECRD, CP_CLSQRY, CP_CNTQRY, CP_ENDQRYRM, CP_EXCSQLIMM, CP_OPNQRY,
    CP_OPNQRYRM, CP_QRYDSC, CP_QRYINSID, CP_RDBCMM, CP_RDBRLLBCK, CP_SECCHKCD, CP_SECCHKRM,
    CP_SECMEC, CP_SQLCARD, encode_reply_dss, extract_sqlstt, pack_ddm_object, pack_ddm_u16,
    read_dss_chain, sql_card,
};

const CP_ENDUOWRM: u16 = 0x220C;

async fn drda_send(
    socket: &mut tokio::net::TcpStream,
    codepoint: u16,
    payload: &[u8],
    chained: bool,
) -> bool {
    let obj = pack_ddm_object(codepoint, payload);
    let bytes = encode_reply_dss(&obj, chained, 1);
    socket.write_all(&bytes).await.is_ok()
}

fn start_mock_drda_server() -> LoopbackServer {
    LoopbackServer::start(|mut stream, ctx: LoopbackContext| async move {
        if read_dss_chain(&mut stream).await.is_err()
            || !drda_send(&mut stream, CP_ACCSECRD, &pack_ddm_u16(CP_SECMEC, 3), false).await
            || read_dss_chain(&mut stream).await.is_err()
            || !drda_send(
                &mut stream,
                CP_SECCHKRM,
                &pack_ddm_object(CP_SECCHKCD, &[0]),
                true,
            )
            .await
            || !drda_send(&mut stream, CP_ACCRDBRM, &[], false).await
        {
            return;
        }

        let conn_id = ctx.conn_id;
        let mut fail_next_commit = false;
        let mut fail_next_rollback = false;

        while let Ok(chain) = read_dss_chain(&mut stream).await {
            if chain.iter().any(|p| p.codepoint == CP_OPNQRY) {
                let sql = extract_sqlstt(&chain).unwrap_or_default();
                ctx.events.push(conn_id, format!("Q:{sql}"));
                if !drda_send(
                    &mut stream,
                    CP_QRYDSC,
                    &[6, 0x76, 0xd0, 0x02, 0x80, 1],
                    true,
                )
                .await
                    || !drda_send(
                        &mut stream,
                        CP_OPNQRYRM,
                        &pack_ddm_object(CP_QRYINSID, &1u64.to_be_bytes()),
                        false,
                    )
                    .await
                {
                    break;
                }
            } else if chain.iter().any(|p| p.codepoint == CP_CNTQRY) {
                if !drda_send(&mut stream, CP_ENDQRYRM, &[], false).await {
                    break;
                }
            } else if chain.iter().any(|p| p.codepoint == CP_CLSQRY) {
                if !drda_send(&mut stream, CP_SQLCARD, &sql_card(0, "00000"), false).await {
                    break;
                }
            } else if chain.iter().any(|p| p.codepoint == CP_RDBCMM) {
                ctx.events.push(conn_id, "COMMIT");
                if fail_next_commit {
                    fail_next_commit = false;
                    if !drda_send(&mut stream, CP_SQLCARD, &sql_card(-911, "40001"), false).await {
                        break;
                    }
                    continue;
                }
                if !drda_send(&mut stream, CP_ENDUOWRM, &[], true).await
                    || !drda_send(&mut stream, CP_SQLCARD, &sql_card(0, "00000"), false).await
                {
                    break;
                }
            } else if chain.iter().any(|p| p.codepoint == CP_RDBRLLBCK) {
                ctx.events.push(conn_id, "ROLLBACK");
                if fail_next_rollback {
                    fail_next_rollback = false;
                    if !drda_send(&mut stream, CP_SQLCARD, &sql_card(-911, "40001"), false).await {
                        break;
                    }
                    continue;
                }
                if !drda_send(&mut stream, CP_ENDUOWRM, &[], true).await
                    || !drda_send(&mut stream, CP_SQLCARD, &sql_card(0, "00000"), false).await
                {
                    break;
                }
            } else if chain.iter().any(|p| p.codepoint == CP_EXCSQLIMM) {
                let sql = extract_sqlstt(&chain).unwrap_or_default();
                let trimmed = sql.trim();
                if trimmed.eq_ignore_ascii_case("ARM_FAIL_COMMIT") {
                    fail_next_commit = true;
                } else if trimmed.eq_ignore_ascii_case("ARM_FAIL_ROLLBACK") {
                    fail_next_rollback = true;
                } else if trimmed.eq_ignore_ascii_case("HOLD_QUERY") {
                    ctx.events.push(conn_id, "E:HOLD_QUERY");
                    let release = ctx.faults.blocked_notifier();
                    let notified = release.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    ctx.faults.mark_blocked_entered();
                    let _ = tokio::time::timeout(Duration::from_secs(5), notified).await;
                }
                ctx.events.push(conn_id, format!("E:{sql}"));
                if !drda_send(&mut stream, CP_SQLCARD, &sql_card(0, "00000"), false).await {
                    break;
                }
            } else if !drda_send(&mut stream, CP_SQLCARD, &sql_card(0, "00000"), false).await {
                break;
            }
        }
    })
}

struct Db2BrokerFixture {
    server: LoopbackServer,
    backend: Db2BrokerBackend,
    pool_id: u64,
}

impl Db2BrokerFixture {
    fn open_with_pool_size(pool_size: u32) -> Self {
        let server = start_mock_drda_server();
        let backend = Db2BrokerBackend::new_capsule_backend();
        let dsn = format!(
            "db2://db2inst1:password@{}:{}/TESTDB",
            server.addr().ip(),
            server.port()
        );
        let pool_id = backend.open_pool(&dsn, pool_size).expect("open pool");
        Self {
            server,
            backend,
            pool_id,
        }
    }
}

impl Drop for Db2BrokerFixture {
    fn drop(&mut self) {
        self.backend.close_pool(self.pool_id);
    }
}

impl BrokerPinningFixture for Db2BrokerFixture {
    type Backend = Db2BrokerBackend;

    fn open() -> Self {
        Self::open_with_pool_size(4)
    }

    fn backend(&self) -> &Self::Backend {
        &self.backend
    }

    fn pool_id(&self) -> u64 {
        self.pool_id
    }

    fn options(&self) -> BrokerContractOptions {
        BrokerContractOptions {
            supports_named_params: false,
            supports_savepoints: true,
            supports_release_savepoint: true,
            probe_sql: "SELECT 1 FROM SYSIBM.SYSDUMMY1",
        }
    }
}

impl FaultInjectableFixture for Db2BrokerFixture {
    fn trigger_dirty_error(&self, pool_id: u64, slot: u32, generation: u64) -> Vec<u8> {
        let arm = self
            .backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    401,
                    slot,
                    generation,
                    Some("ARM_FAIL_COMMIT"),
                    None,
                ),
            )
            .expect("arm fail commit");
        assert_eq!(decode_response_status(&arm), (0, None));
        self.backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Commit, 405, slot, generation, None, None),
            )
            .expect("failed commit")
    }

    fn assert_dirty_conn_discarded(&self) {
        let ev = self.server.events().snapshot();
        let dirty_cid = ev
            .iter()
            .find(|(_, s)| s == "E:ARM_FAIL_COMMIT")
            .expect("ARM_FAIL_COMMIT logged")
            .0;
        let clean_cid = ev
            .iter()
            .find(|(_, s)| s == "Q:SELECT 1 FROM SYSIBM.SYSDUMMY1")
            .expect("probe logged")
            .0;
        assert_ne!(
            dirty_cid, clean_cid,
            "failed COMMIT connection must be discarded, not reused"
        );
    }
}

broker_pinning_suite!(fixture = Db2BrokerFixture, dirty_conn = true);

#[test]
fn db2_broker_session_pinning_failed_rollback_and_close_drain() {
    let fixture = Db2BrokerFixture::open_with_pool_size(1);
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();

    let ev_start = fixture.server.events().len();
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
    let snap = fixture.server.events().snapshot();
    let slice = &snap[ev_start..];
    let exec_cid = slice
        .iter()
        .find(|(_, s)| s == "E:INSERT INTO items VALUES (1)")
        .expect("Execute logged")
        .0;
    for prefix in [
        "E:SAVEPOINT sp_db2",
        "E:ROLLBACK TO SAVEPOINT sp_db2",
        "E:RELEASE SAVEPOINT sp_db2",
        "COMMIT",
    ] {
        let cid = slice
            .iter()
            .find(|(_, s)| s.starts_with(prefix))
            .unwrap_or_else(|| panic!("{prefix} logged"))
            .0;
        assert_eq!(cid, exec_cid);
    }

    // Failed ROLLBACK on a 1-connection pool must discard the dirty connection.
    for (req_id, op, sql) in [
        (201, DbRpcOp::Begin, None),
        (202, DbRpcOp::Execute, Some("ARM_FAIL_ROLLBACK")),
    ] {
        let r = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 2, sql, None))
            .unwrap();
        assert_eq!(decode_response_status(&r), (0, None));
    }
    let failed_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 203, 0, 2, None, None),
        )
        .unwrap();
    assert_ne!(decode_response_status(&failed_rb).0, 0);
    let after_rb = backend
        .execute(
            pool_id,
            &encode_request_frame(
                DbRpcOp::Execute,
                204,
                0,
                0,
                Some("SELECT 102 FROM SYSIBM.SYSDUMMY1"),
                None,
            ),
        )
        .unwrap();
    assert_eq!(decode_response_status(&after_rb), (0, None));
    let ev = fixture.server.events().snapshot();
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

    // close_pool drains and rolls back active pinned transaction.
    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 300, 5, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_close), (0, None));
    let ev_before_close = fixture.server.events().len();
    let close_start = Instant::now();
    backend.close_pool(pool_id);
    assert!(
        close_start.elapsed() < Duration::from_secs(2),
        "close_pool must drain active pinned connections immediately"
    );
    assert!(
        fixture.server.events().snapshot()[ev_before_close..]
            .iter()
            .any(|(_, s)| s == "ROLLBACK"),
        "close_pool must roll back active pinned transaction"
    );
}

#[test]
fn db2_broker_cancel_is_per_lease_scoped_and_fences_stale_generations() {
    let fixture = Db2BrokerFixture::open();
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();

    for (req_id, slot) in [(1, 0u32), (2, 1u32)] {
        let r = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, req_id, slot, 1, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&r), (0, None));
    }

    let backend_bg = backend.clone();
    let hold_thread = thread::spawn(move || {
        backend_bg
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, 3, 0, 1, Some("HOLD_QUERY"), None),
            )
            .unwrap()
    });
    fixture
        .server
        .faults()
        .wait_blocked(1, Duration::from_secs(3));

    for (req_id, slot, gen_id) in [(4, 1, 1), (5, 0, 0)] {
        let r = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, req_id, slot, gen_id, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&r), (0, None));
    }

    let (c0_st, c0_msg) = decode_response_status(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 6, 0, 1, None, None),
            )
            .unwrap(),
    );
    assert_ne!(c0_st, 0);
    assert!(
        c0_msg
            .unwrap_or_default()
            .contains("did not provide an RDB interrupt token")
    );

    fixture.server.faults().release_blocked();
    assert_eq!(
        decode_response_status(&hold_thread.join().expect("hold thread")),
        (0, None)
    );
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 7, 0, 1, None, None),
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
                    &encode_request_frame(DbRpcOp::Begin, 8, 0, 2, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    let (sc_st, sc_msg) = decode_response_status(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 9, 0, 1, None, None),
            )
            .unwrap(),
    );
    assert_ne!(sc_st, 0);
    assert!(
        sc_msg
            .unwrap_or_default()
            .contains("stale lease generation")
    );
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

    let _ = backend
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
    for (req_id, op, gen_id, sql) in [
        (401, DbRpcOp::Execute, 0, Some("DELETE FROM vtb_pin_test")),
        (402, DbRpcOp::Begin, 1, None),
        (
            403,
            DbRpcOp::Execute,
            1,
            Some("INSERT INTO vtb_pin_test VALUES (7)"),
        ),
        (404, DbRpcOp::Rollback, 1, None),
    ] {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(op, req_id, 0, gen_id, sql, None),
            )
            .expect("live db2 op");
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    backend.close_pool(pool_id);
}
