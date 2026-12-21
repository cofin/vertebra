use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::time::Duration;

use _mssql::broker::MssqlBrokerBackend;
use tokio::io::AsyncWriteExt;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_test_support::broker::{
    BrokerContractOptions, BrokerPinningFixture, CancellableFixture, FaultInjectableFixture,
    decode_response, decode_response_status, encode_request_frame,
};
use vertebra_test_support::broker_pinning_suite;
use vertebra_test_support::loopback::{LoopbackContext, LoopbackServer};
use vertebra_test_support::wire::tds::{
    PKT_ATTENTION, PKT_LOGIN7, PKT_PRELOGIN, PKT_RPC, PKT_SQL_BATCH, PKT_TABULAR_RESULT,
    PKT_TRANS_MGR, append_done_token, append_loginack_token, append_single_int_resultset,
    build_prelogin_response_not_supported, decode_utf16le_ascii_lossy, decode_utf16le_search_text,
    read_tds_message, wrap_tds_packet,
};

fn start_mock_mssql_server() -> LoopbackServer {
    LoopbackServer::start(|mut stream, ctx: LoopbackContext| async move {
        let Ok((PKT_PRELOGIN, _)) = read_tds_message(&mut stream).await else {
            return;
        };
        if stream
            .write_all(&build_prelogin_response_not_supported())
            .await
            .is_err()
        {
            return;
        }
        let Ok((PKT_LOGIN7, _)) = read_tds_message(&mut stream).await else {
            return;
        };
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

        let conn_id = ctx.conn_id;
        while !ctx.stop.load(Ordering::Acquire) {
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
                            ctx.events.push(conn_id, "TM:BEGIN");
                            resp.extend_from_slice(&[0xE3, 11, 0, 8, 8]);
                            resp.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
                            resp.push(0);
                        }
                        7 => {
                            ctx.events.push(conn_id, "TM:COMMIT");
                            resp.extend_from_slice(&[0xE3, 11, 0, 9, 0, 8]);
                            resp.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
                        }
                        8 => {
                            ctx.events.push(conn_id, "TM:ROLLBACK");
                            resp.extend_from_slice(&[0xE3, 11, 0, 10, 0, 8]);
                            resp.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
                        }
                        _ => ctx.events.push(conn_id, "TM:SAVE"),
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
                    ctx.events.push(conn_id, format!("B:{batch}"));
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
                        ctx.events.push(conn_id, "R:DROP_CONN");
                        drop(stream);
                        break;
                    }
                    if search.contains("SLOW_QUERY") {
                        ctx.events.push(conn_id, "R:SLOW_QUERY");
                        let release = ctx.faults.blocked_notifier();
                        let notified = release.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        ctx.faults.mark_blocked_entered();
                        tokio::select! {
                            () = tokio::time::sleep(Duration::from_secs(10)) => panic!("broker query was neither cancelled nor released"),
                            attn = read_tds_message(&mut stream) => {
                                if matches!(attn, Ok((PKT_ATTENTION, _))) {
                                    ctx.events.push(conn_id, "ATTENTION");
                                    let mut resp = Vec::new();
                                    append_done_token(&mut resp, 0xFD, 0x0020, 0, 0);
                                    if stream
                                        .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                } else {
                                    break;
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
                    let label = if search.contains("SELECT 7") {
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
                    ctx.events.push(conn_id, label);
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
                    ctx.events.push(conn_id, "ATTENTION");
                    let mut resp = Vec::new();
                    append_done_token(&mut resp, 0xFD, 0x0020, 0, 0);
                    let _ = stream
                        .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                        .await;
                }
                _ => break,
            }
        }
    })
}

struct MssqlBrokerFixture {
    server: LoopbackServer,
    backend: MssqlBrokerBackend,
    pool_id: u64,
}

impl MssqlBrokerFixture {
    fn open_with_pool_size(pool_size: u32) -> Self {
        let server = start_mock_mssql_server();
        let backend = MssqlBrokerBackend::new_capsule_backend();
        let dsn = format!(
            "mssql://sa:Secret123!@{}:{}/tempdb?encrypt=disabled",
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

impl Drop for MssqlBrokerFixture {
    fn drop(&mut self) {
        self.backend.close_pool(self.pool_id);
    }
}

impl BrokerPinningFixture for MssqlBrokerFixture {
    type Backend = MssqlBrokerBackend;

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
            supports_release_savepoint: false,
            probe_sql: "SELECT 1",
        }
    }
}

impl FaultInjectableFixture for MssqlBrokerFixture {
    fn trigger_dirty_error(&self, pool_id: u64, slot: u32, generation: u64) -> Vec<u8> {
        self.backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    401,
                    slot,
                    generation,
                    Some("SELECT DROP_CONN"),
                    None,
                ),
            )
            .expect("drop conn frame")
    }

    fn assert_dirty_conn_discarded(&self) {
        let ev = self.server.events().snapshot();
        let drop_cid = ev
            .iter()
            .find(|(_, s)| s == "R:DROP_CONN")
            .expect("DROP_CONN logged")
            .0;
        let fresh_cid = ev
            .iter()
            .find(|(_, s)| s == "R:SELECT 1")
            .expect("SELECT 1 logged")
            .0;
        assert_ne!(drop_cid, fresh_cid, "broken session must not be reused");
        assert!(self.server.accepts() >= 2);
    }
}

impl CancellableFixture for MssqlBrokerFixture {
    fn slow_query_sql(&self) -> &'static str {
        "SELECT SLOW_QUERY"
    }

    fn wait_slow_queries_entered(&self, count: usize) {
        self.server
            .faults()
            .wait_blocked(count, Duration::from_secs(5));
    }

    fn release_slow_queries(&self) {
        self.server.faults().release_blocked();
    }

    fn assert_cancel_targeted_only_cancelled_slot(&self) {
        let ev = self.server.events().snapshot();
        let attn_cids: Vec<usize> = ev
            .iter()
            .filter(|(_, s)| s == "ATTENTION")
            .map(|(cid, _)| *cid)
            .collect();
        assert_eq!(attn_cids.len(), 1);
        let commit_cid = ev
            .iter()
            .find(|(_, s)| s == "TM:COMMIT")
            .expect("slot 1 TM:COMMIT logged")
            .0;
        assert_ne!(attn_cids[0], commit_cid);
    }
}

broker_pinning_suite!(
    fixture = MssqlBrokerFixture,
    dirty_conn = true,
    cancel = true
);

#[test]
fn mssql_broker_session_pinning_clone_state_and_savepoint_fencing() {
    let fixture = MssqlBrokerFixture::open_with_pool_size(1);
    let backend = fixture.backend();
    let cloned = backend.clone();
    let pool_id = fixture.pool_id();
    let dsn = format!(
        "mssql://sa:Secret123!@{}:{}/tempdb?encrypt=disabled",
        fixture.server.addr().ip(),
        fixture.server.port()
    );
    assert!(backend.open_pool(&dsn, 0).is_err());

    let ev_start = fixture.server.events().len();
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
        let resp = cloned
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

    // Malformed savepoint names with higher generation must be rejected before evicting active pin.
    for (req_id, op) in [
        (106, DbRpcOp::Savepoint),
        (107, DbRpcOp::RollbackToSavepoint),
    ] {
        let bad = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(op, req_id, 1, 99, None, Some("bad; DROP TABLE x")),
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

    let commit = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 108, 1, 1, None, None),
        )
        .expect("commit");
    assert_eq!(decode_response_status(&commit), (0, None));

    let snap = fixture.server.events().snapshot();
    let slice = &snap[ev_start..];
    let begin_cid = slice
        .iter()
        .find(|(_, s)| s == "TM:BEGIN")
        .expect("TM:BEGIN")
        .0;
    let exec_cid = slice
        .iter()
        .find(|(_, s)| s == "R:INSERT INTO items VALUES (1)")
        .expect("Execute DML")
        .0;
    let commit_cid = slice
        .iter()
        .find(|(_, s)| s == "TM:COMMIT")
        .expect("TM:COMMIT")
        .0;
    assert_eq!(exec_cid, begin_cid);
    assert_eq!(commit_cid, begin_cid);
}

#[test]
fn mssql_concurrent_unpinned_slot_cancels_do_not_overwrite() {
    let fixture = MssqlBrokerFixture::open();
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();

    let (res_a, res_b) = std::thread::scope(|scope| {
        let h1 = scope.spawn(|| {
            decode_response(
                &backend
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
                    .unwrap(),
            )
        });
        let h2 = scope.spawn(|| {
            decode_response(
                &backend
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
                    .unwrap(),
            )
        });

        fixture.wait_slow_queries_entered(2);
        let cancel_resp = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 612, 3, 1, None, None),
            )
            .unwrap();
        assert_eq!(decode_response_status(&cancel_resp), (0, None));

        (h1.join().unwrap(), h2.join().unwrap())
    });

    for response in [res_a, res_b] {
        assert_eq!(response.status, 1);
        assert_eq!(response.err_class.as_deref(), Some("QueryCancelledError"));
    }
    let attn_cids: BTreeSet<usize> = fixture
        .server
        .events()
        .snapshot()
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
