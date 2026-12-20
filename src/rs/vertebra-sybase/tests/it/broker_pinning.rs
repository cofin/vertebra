use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use _sybase::broker::SybaseBrokerBackend;
use _sybase::tds::login::TDS_LOG_SUCCEED;
use _sybase::tds::packet::{
    DEFAULT_MAX_MESSAGE_BYTES, PacketType, TdsPacketStream, write_tds_message,
};
use _sybase::tds::requests::{
    TDS_DYN_DEALLOC, TDS_DYN_EXEC, TDS_DYN_PREPARE, TDS_TOKEN_DYNAMIC, TDS_TOKEN_LANGUAGE,
};
use _sybase::tds::tokens::DoneStatus;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_test_support::broker::{
    BrokerContractOptions, BrokerPinningFixture, CancellableFixture, FaultInjectableFixture,
    decode_response, decode_response_status, encode_request_frame,
};
use vertebra_test_support::broker_pinning_suite;
use vertebra_test_support::loopback::{LoopbackContext, LoopbackServer};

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
    for env in [
        &[1, 6, b'm', b'a', b's', b't', b'e', b'r', 0][..],
        &[4, 4, b'4', b'0', b'9', b'6', 3, b'5', b'1', b'2'][..],
    ] {
        buf.push(0xE3);
        buf.extend_from_slice(&(env.len() as u16).to_le_bytes());
        buf.extend_from_slice(env);
    }
    let ack = [
        TDS_LOG_SUCCEED,
        5,
        0,
        0,
        0,
        3,
        b'A',
        b'S',
        b'E',
        16,
        0,
        0,
        0,
    ];
    buf.push(0xAD);
    buf.extend_from_slice(&(ack.len() as u16).to_le_bytes());
    buf.extend_from_slice(&ack);
    push_done(buf, 0, 0);
}

fn done_status(in_xact: bool) -> u16 {
    if in_xact {
        DoneStatus::COUNT | DoneStatus::INXACT
    } else {
        DoneStatus::COUNT
    }
}

fn start_mock_sybase_server() -> (LoopbackServer, Arc<Mutex<Vec<usize>>>) {
    let closed_conns: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
    let closed_srv = Arc::clone(&closed_conns);

    let server = LoopbackServer::start(move |mut stream, ctx: LoopbackContext| {
        let closed_log = Arc::clone(&closed_srv);
        async move {
            let conn_id = ctx.conn_id;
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
                    ctx.events.push(conn_id, "ATTN");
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
                    if matches!(dyn_op, TDS_DYN_PREPARE | TDS_DYN_DEALLOC | TDS_DYN_EXEC) {
                        let mut reply = Vec::new();
                        let count = i32::from(dyn_op == TDS_DYN_EXEC);
                        push_done(&mut reply, done_status(in_xact), count);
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
                    ctx.events.push(conn_id, "E:HOLD_QUERY");
                    let release = ctx.faults.blocked_notifier();
                    let notified = release.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    ctx.faults.mark_blocked_entered();
                    tokio::select! {
                            () = tokio::time::sleep(Duration::from_secs(10)) => panic!("broker query was neither cancelled nor released"),
                        msg = pkt.read_full_message(&mut stream, DEFAULT_MAX_MESSAGE_BYTES) => {
                            if matches!(msg, Ok((PacketType::Attention, _, _))) {
                                ctx.events.push(conn_id, "ATTN");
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
                            } else {
                                break;
                            }
                        }
                        () = &mut notified => {
                            let mut reply = Vec::new();
                            push_done(&mut reply, done_status(in_xact), 1);
                            if write_tds_message(&mut stream, PacketType::Reply, &reply, 4096)
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                    continue;
                }
                if upper == "BREAK_SOCKET" {
                    ctx.events.push(conn_id, "E:BREAK_SOCKET");
                    break;
                }

                let mut reply = Vec::new();
                if upper == "ARM_FAIL_ROLLBACK" {
                    fail_next_rollback = true;
                    ctx.events.push(conn_id, "E:ARM_FAIL_ROLLBACK");
                    push_done(&mut reply, done_status(in_xact), 0);
                } else if upper == "BEGIN TRANSACTION" {
                    in_xact = true;
                    ctx.events.push(conn_id, "Q:BEGIN");
                    push_done(&mut reply, done_status(true), 0);
                } else if upper == "COMMIT TRANSACTION" {
                    in_xact = false;
                    ctx.events.push(conn_id, "Q:COMMIT");
                    push_done(&mut reply, DoneStatus::COUNT, 0);
                } else if upper == "ROLLBACK TRANSACTION" {
                    ctx.events.push(conn_id, "Q:ROLLBACK");
                    if fail_next_rollback {
                        fail_next_rollback = false;
                        push_eed(
                            &mut reply,
                            50000,
                            16,
                            "42000",
                            "rollback failed leaving tx open",
                        );
                        push_done(&mut reply, DoneStatus::ERROR | DoneStatus::INXACT, 0);
                    } else {
                        in_xact = false;
                        push_done(&mut reply, DoneStatus::COUNT, 0);
                    }
                } else if let Some(sp) = trimmed.strip_prefix("SAVE TRANSACTION ") {
                    ctx.events.push(conn_id, format!("Q:SAVEPOINT:{sp}"));
                    push_done(&mut reply, done_status(in_xact), 0);
                } else if let Some(sp) = trimmed.strip_prefix("ROLLBACK TRANSACTION ") {
                    ctx.events.push(conn_id, format!("Q:ROLLBACK_SP:{sp}"));
                    push_done(&mut reply, done_status(in_xact), 0);
                } else {
                    ctx.events.push(conn_id, format!("E:{trimmed}"));
                    push_done(&mut reply, done_status(in_xact), 1);
                }

                if write_tds_message(&mut stream, PacketType::Reply, &reply, 4096)
                    .await
                    .is_err()
                {
                    break;
                }
            }
            closed_log.lock().unwrap().push(conn_id);
        }
    });

    (server, closed_conns)
}

struct SybaseBrokerFixture {
    server: LoopbackServer,
    closed_conns: Arc<Mutex<Vec<usize>>>,
    backend: SybaseBrokerBackend,
    pool_id: u64,
}

impl SybaseBrokerFixture {
    fn open_with_pool_size(pool_size: u32) -> Self {
        let (server, closed_conns) = start_mock_sybase_server();
        let backend = SybaseBrokerBackend::new_capsule_backend();
        let dsn = format!(
            "sybase://sa@{}:{}/master?password_encryption=disabled&query_timeout_ms=5000",
            server.addr().ip(),
            server.port()
        );
        let pool_id = backend.open_pool(&dsn, pool_size).expect("open pool");
        Self {
            server,
            closed_conns,
            backend,
            pool_id,
        }
    }
}

impl Drop for SybaseBrokerFixture {
    fn drop(&mut self) {
        self.backend.close_pool(self.pool_id);
    }
}

impl BrokerPinningFixture for SybaseBrokerFixture {
    type Backend = SybaseBrokerBackend;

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

impl FaultInjectableFixture for SybaseBrokerFixture {
    fn trigger_dirty_error(&self, pool_id: u64, slot: u32, generation: u64) -> Vec<u8> {
        self.backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    401,
                    slot,
                    generation,
                    Some("BREAK_SOCKET"),
                    None,
                ),
            )
            .expect("break socket frame")
    }

    fn assert_dirty_conn_discarded(&self) {
        let ev = self.server.events().snapshot();
        let broken_cid = ev
            .iter()
            .find(|(_, s)| s == "E:BREAK_SOCKET")
            .expect("BREAK_SOCKET logged")
            .0;
        let clean_cid = ev
            .iter()
            .find(|(_, s)| s == "E:SELECT 1")
            .expect("SELECT 1 logged")
            .0;
        assert_ne!(broken_cid, clean_cid, "broken session must not be reused");
        assert!(self.server.accepts() >= 2);
    }
}

impl CancellableFixture for SybaseBrokerFixture {
    fn slow_query_sql(&self) -> &'static str {
        "HOLD_QUERY"
    }

    fn wait_slow_queries_entered(&self, count: usize) {
        self.server
            .faults()
            .wait_blocked(count, Duration::from_secs(3));
    }

    fn release_slow_queries(&self) {
        self.server.faults().release_blocked();
    }

    fn assert_cancel_targeted_only_cancelled_slot(&self) {
        let ev = self.server.events().snapshot();
        let attn_cids: Vec<usize> = ev
            .iter()
            .filter(|(_, s)| s == "ATTN")
            .map(|(cid, _)| *cid)
            .collect();
        assert_eq!(attn_cids.len(), 1);
        let commit_cid = ev
            .iter()
            .find(|(_, s)| s == "Q:COMMIT")
            .expect("slot 1 Q:COMMIT logged")
            .0;
        assert_ne!(attn_cids[0], commit_cid);
    }
}

broker_pinning_suite!(
    fixture = SybaseBrokerFixture,
    dirty_conn = true,
    cancel = true
);

#[test]
fn sybase_broker_session_pinning_failed_rollback_and_close_drain() {
    let fixture = SybaseBrokerFixture::open();
    let backend = fixture.backend();
    let cloned = backend.clone();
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
        (103, DbRpcOp::Savepoint, None, Some("sp_syb")),
        (104, DbRpcOp::RollbackToSavepoint, None, Some("sp_syb")),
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
                &encode_request_frame(DbRpcOp::ReleaseSavepoint, 105, 1, 1, None, Some("sp_syb")),
            )
            .expect("release savepoint"),
    );
    assert_eq!(rel.status, 1);
    assert_eq!(rel.err_class.as_deref(), Some("NotSupportedError"));
    assert_eq!(
        decode_response_status(
            &cloned
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 106, 1, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    let snap = fixture.server.events().snapshot();
    let slice = &snap[ev_start..];
    let begin_cid = slice.iter().find(|(_, s)| s == "Q:BEGIN").unwrap().0;
    for label in ["Q:SAVEPOINT:sp_syb", "Q:ROLLBACK_SP:sp_syb", "Q:COMMIT"] {
        assert_eq!(slice.iter().find(|(_, s)| s == label).unwrap().0, begin_cid);
    }

    // Failed rollback leaving in_transaction=true evicts and closes the session.
    for (req_id, op, sql) in [
        (400, DbRpcOp::Begin, None),
        (401, DbRpcOp::Execute, Some("ARM_FAIL_ROLLBACK")),
    ] {
        assert_eq!(
            decode_response_status(
                &backend
                    .execute(pool_id, &encode_request_frame(op, req_id, 4, 1, sql, None))
                    .unwrap()
            ),
            (0, None)
        );
    }
    let failed_rb_cid = fixture
        .server
        .events()
        .snapshot()
        .iter()
        .find(|(_, s)| s == "E:ARM_FAIL_ROLLBACK")
        .unwrap()
        .0;
    assert_ne!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Rollback, 402, 4, 1, None, None),
                )
                .unwrap()
        )
        .0,
        0
    );
    let post_start = fixture.server.events().len();
    for i in 0..4u64 {
        assert_eq!(
            decode_response_status(
                &backend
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
                    .unwrap()
            ),
            (0, None)
        );
    }
    let used_cids: HashSet<usize> = fixture.server.events().snapshot()[post_start..]
        .iter()
        .filter(|(_, s)| s == "E:SELECT 'healthy'")
        .map(|(cid, _)| *cid)
        .collect();
    assert!(!used_cids.contains(&failed_rb_cid));

    // close_pool drains and rolls back active pinned transactions before closing.
    assert_eq!(
        decode_response_status(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 130, 8, 1, None, None),
                )
                .unwrap()
        ),
        (0, None)
    );
    let ev_before_close = fixture.server.events().len();
    let close_start = Instant::now();
    backend.close_pool(pool_id);
    assert!(
        close_start.elapsed() < Duration::from_secs(2),
        "close_pool must drain active pinned sessions immediately"
    );
    assert!(
        fixture.server.events().snapshot()[ev_before_close..]
            .iter()
            .any(|(_, s)| s == "Q:ROLLBACK"),
        "close_pool must roll back active pinned sessions before closing"
    );
    assert!(
        fixture
            .closed_conns
            .lock()
            .unwrap()
            .contains(&failed_rb_cid)
    );
}

#[test]
fn sybase_broker_rejects_invalid_savepoint_before_evicting_active_pin() {
    let fixture = SybaseBrokerFixture::open_with_pool_size(2);
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();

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

    let ev_before_invalid = fixture.server.events().len();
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

    assert!(
        !fixture.server.events().snapshot()[ev_before_invalid..]
            .iter()
            .any(|(_, s)| s == "Q:ROLLBACK"),
        "invalid savepoint frame must not evict active pinned transaction"
    );

    assert_eq!(
        decode_response_status(
            &backend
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
                .unwrap()
        ),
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
    let ev = fixture.server.events().snapshot();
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
