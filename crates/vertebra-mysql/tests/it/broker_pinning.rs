use std::collections::HashMap;
use std::sync::atomic::Ordering;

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
use tokio::net::TcpStream;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_db::BrokerPoolBackend;
use vertebra_test_support::broker::{
    BrokerContractOptions, BrokerPinningFixture, FaultInjectableFixture, decode_response_status,
    encode_request_frame,
};
use vertebra_test_support::broker_pinning_suite;
use vertebra_test_support::loopback::{LoopbackContext, LoopbackServer};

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

async fn write_mysql_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) -> bool {
    let pkt = encode_mysql_packet(seq, payload);
    stream.write_all(&pkt).await.is_ok() && stream.flush().await.is_ok()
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

fn status_flags(in_tx: bool) -> u16 {
    let mut f = StatusFlags::SERVER_STATUS_AUTOCOMMIT.bits();
    if in_tx {
        f |= StatusFlags::SERVER_STATUS_IN_TRANS.bits();
    }
    f
}

fn start_mock_mysql_server() -> LoopbackServer {
    LoopbackServer::start(|mut stream, ctx: LoopbackContext| async move {
        let cid = ctx.conn_id;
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
        let mut read_buf = Vec::new();
        if !write_mysql_packet(&mut stream, 0, &hs.encode_payload()).await {
            return;
        }
        let Some((auth_seq, _)) = read_mysql_packet(&mut stream, &mut read_buf).await else {
            return;
        };
        let ok_auth = encode_ok_packet(0, 0, status_flags(false), 0);
        if !write_mysql_packet(&mut stream, auth_seq.wrapping_add(1), &ok_auth).await {
            return;
        }

        let mut in_tx = false;
        let mut fail_next_commit = false;
        let mut fail_next_rollback = false;
        let mut next_stmt_id = 1u32;
        let mut stmts: HashMap<u32, String> = HashMap::new();

        while !ctx.stop.load(Ordering::Acquire) {
            let Some((seq, payload)) = read_mysql_packet(&mut stream, &mut read_buf).await else {
                break;
            };
            if payload.is_empty() {
                break;
            }
            let mut out_seq = seq.wrapping_add(1);
            match payload[0] {
                0x01 => break,
                0x02 | 0x0E | 0x1A | 0x1F => {
                    if payload[0] == 0x1F {
                        in_tx = false;
                        stmts.clear();
                    }
                    let ok = encode_ok_packet(0, 0, status_flags(in_tx), 0);
                    if !write_mysql_packet(&mut stream, out_seq, &ok).await {
                        break;
                    }
                }
                0x03 => {
                    let sql = String::from_utf8_lossy(&payload[1..]).into_owned();
                    let upper = sql.trim().to_ascii_uppercase();
                    ctx.events.push(cid, format!("Q:{sql}"));
                    if upper == "COMMIT" && fail_next_commit {
                        fail_next_commit = false;
                        let err = encode_err_packet(1213, b"40001", "mock commit failure");
                        if !write_mysql_packet(&mut stream, out_seq, &err).await {
                            break;
                        }
                        continue;
                    }
                    if upper == "ROLLBACK" && fail_next_rollback {
                        fail_next_rollback = false;
                        let err = encode_err_packet(1205, b"HY000", "mock rollback failure");
                        if !write_mysql_packet(&mut stream, out_seq, &err).await {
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
                    if !write_mysql_packet(&mut stream, out_seq, &ok).await {
                        break;
                    }
                }
                0x16 => {
                    let sql = String::from_utf8_lossy(&payload[1..]).into_owned();
                    let stmt_id = next_stmt_id;
                    next_stmt_id += 1;
                    let is_select = sql.trim_start().to_ascii_uppercase().starts_with("SELECT");
                    stmts.insert(stmt_id, sql);
                    let num_cols: u16 = u16::from(is_select);
                    let mut prep_ok = Vec::with_capacity(12);
                    prep_ok.push(0x00);
                    prep_ok.extend_from_slice(&stmt_id.to_le_bytes());
                    prep_ok.extend_from_slice(&num_cols.to_le_bytes());
                    prep_ok.extend_from_slice(&0u16.to_le_bytes());
                    prep_ok.push(0x00);
                    prep_ok.extend_from_slice(&0u16.to_le_bytes());
                    if !write_mysql_packet(&mut stream, out_seq, &prep_ok).await {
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
                        let eof = encode_eof_packet(0, status_flags(in_tx));
                        if !write_mysql_packet(&mut stream, out_seq, &col).await
                            || !write_mysql_packet(&mut stream, out_seq.wrapping_add(1), &eof).await
                        {
                            break;
                        }
                    }
                }
                0x17 => {
                    let stmt_id =
                        u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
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
                    ctx.events.push(cid, format!("E:{sql}"));
                    if is_select {
                        let mut cnt = Vec::new();
                        encode_lenenc_int(1, &mut cnt);
                        let col = encode_column_definition_41(
                            "vtb",
                            "vtb",
                            "val",
                            ColumnType::MYSQL_TYPE_LONGLONG as u8,
                            0,
                            0,
                        );
                        let eof = encode_eof_packet(0, status_flags(in_tx));
                        let row = encode_binary_row_packet(
                            &[DecodedCell::Int(1)],
                            &[("val".to_string(), ColumnType::MYSQL_TYPE_LONGLONG as u8)],
                        );
                        let packets: [&[u8]; 5] = [&cnt, &col, &eof, &row, &eof];
                        let mut ok_write = true;
                        for pkt in packets {
                            if !write_mysql_packet(&mut stream, out_seq, pkt).await {
                                ok_write = false;
                                break;
                            }
                            out_seq = out_seq.wrapping_add(1);
                        }
                        if !ok_write {
                            break;
                        }
                    } else {
                        let ok = encode_ok_packet(1, 0, status_flags(in_tx), 0);
                        if !write_mysql_packet(&mut stream, out_seq, &ok).await {
                            break;
                        }
                    }
                }
                0x19 => {
                    if payload.len() >= 5 {
                        let stmt_id =
                            u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
                        stmts.remove(&stmt_id);
                    }
                }
                _ => {
                    let ok = encode_ok_packet(0, 0, status_flags(in_tx), 0);
                    if !write_mysql_packet(&mut stream, out_seq, &ok).await {
                        break;
                    }
                }
            }
        }
    })
}

struct MySqlBrokerFixture {
    server: LoopbackServer,
    backend: MySQLBrokerBackend,
    pool_id: u64,
}

impl MySqlBrokerFixture {
    fn open_with_pool_size(pool_size: u32) -> Self {
        let server = start_mock_mysql_server();
        let backend = MySQLBrokerBackend::new();
        let dsn = format!(
            "mysql://root@{}:{}/prod?ssl_mode=disable",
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

impl Drop for MySqlBrokerFixture {
    fn drop(&mut self) {
        self.backend.close_pool(self.pool_id);
    }
}

impl BrokerPinningFixture for MySqlBrokerFixture {
    type Backend = MySQLBrokerBackend;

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
        BrokerContractOptions::default()
    }
}

impl FaultInjectableFixture for MySqlBrokerFixture {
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
        let resp = self
            .backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Commit, 405, slot, generation, None, None),
            )
            .expect("failed commit");
        let (_, msg) = decode_response_status(&resp);
        assert!(msg.unwrap_or_default().contains("mock commit failure"));
        resp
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
            .find(|(_, s)| s == "E:SELECT 1")
            .expect("probe logged")
            .0;
        assert_ne!(
            dirty_cid, clean_cid,
            "failed COMMIT connection must be disconnected, not reused"
        );
    }
}

broker_pinning_suite!(fixture = MySqlBrokerFixture, dirty_conn = true);

#[test]
fn mysql_broker_session_pinning_failed_rollback_and_close_drain() {
    let fixture = MySqlBrokerFixture::open_with_pool_size(1);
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
        (103, DbRpcOp::Savepoint, None, Some("sp_my")),
        (104, DbRpcOp::RollbackToSavepoint, None, Some("sp_my")),
        (105, DbRpcOp::ReleaseSavepoint, None, Some("sp_my")),
        (106, DbRpcOp::Commit, None, None),
    ] {
        let resp = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 1, 1, sql, sp))
            .expect("pinned op");
        assert_eq!(decode_response_status(&resp), (0, None));
    }
    let snap = fixture.server.events().snapshot();
    let slice = &snap[ev_start..];
    let begin_cid = slice
        .iter()
        .find(|(_, s)| s == "Q:START TRANSACTION")
        .expect("START TRANSACTION logged")
        .0;
    for label in [
        "E:INSERT INTO items VALUES (1)",
        "Q:SAVEPOINT `sp_my`",
        "Q:ROLLBACK TO SAVEPOINT `sp_my`",
        "Q:RELEASE SAVEPOINT `sp_my`",
        "Q:COMMIT",
    ] {
        let cid = slice
            .iter()
            .find(|(_, s)| s == label)
            .unwrap_or_else(|| panic!("{label} logged"))
            .0;
        assert_eq!(cid, begin_cid);
    }

    // Failed ROLLBACK on a 1-connection pool must disconnect instead of reusing.
    for (req_id, op, sql) in [
        (201, DbRpcOp::Begin, None),
        (202, DbRpcOp::Execute, Some("ARM_FAIL_ROLLBACK")),
    ] {
        let r = backend
            .execute(pool_id, &encode_request_frame(op, req_id, 0, 2, sql, None))
            .unwrap();
        assert_eq!(decode_response_status(&r), (0, None));
    }
    let (frb_st, frb_msg) = decode_response_status(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 203, 0, 2, None, None),
            )
            .unwrap(),
    );
    assert_ne!(frb_st, 0);
    assert!(
        frb_msg
            .unwrap_or_default()
            .contains("mock rollback failure")
    );
    let next = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 204, 0, 0, Some("SELECT 102"), None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&next), (0, None));
    let ev = fixture.server.events().snapshot();
    let dirty_rb_cid = ev
        .iter()
        .find(|(_, s)| s == "E:ARM_FAIL_ROLLBACK")
        .expect("ARM_FAIL_ROLLBACK logged")
        .0;
    let clean_rb_cid = ev
        .iter()
        .find(|(_, s)| s == "E:SELECT 102")
        .expect("SELECT 102 logged")
        .0;
    assert_ne!(
        dirty_rb_cid, clean_rb_cid,
        "failed ROLLBACK connection must be disconnected, not reused"
    );

    // close_pool rolls back active pinned transaction.
    let b_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 300, 5, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b_close), (0, None));
    let ev_before_close = fixture.server.events().len();
    backend.close_pool(pool_id);
    assert!(
        fixture.server.events().snapshot()[ev_before_close..]
            .iter()
            .any(|(_, s)| s == "Q:ROLLBACK"),
        "close_pool must roll back active pinned transaction"
    );
}

#[test]
fn mysql_broker_cancel_is_per_lease_scoped_and_fences_stale_generations() {
    let fixture = MySqlBrokerFixture::open();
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

    let begins: Vec<usize> = fixture
        .server
        .events()
        .snapshot()
        .iter()
        .filter(|(_, s)| s == "Q:START TRANSACTION")
        .map(|(cid, _)| *cid)
        .collect();
    assert_eq!(begins.len(), 2);
    assert_ne!(begins[0], begins[1]);
    let (cid0, cid1) = (begins[0], begins[1]);

    let ev_before_unleased = fixture.server.events().len();
    let cancel_unleased = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 30, 0, 0, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel_unleased), (0, None));
    assert!(
        !fixture.server.events().snapshot()[ev_before_unleased..]
            .iter()
            .any(|(_, s)| s.starts_with("Q:KILL QUERY ")),
        "generation=0 Cancel must not issue KILL QUERY against pinned connections"
    );

    let ev_before_c0 = fixture.server.events().len();
    let cancel0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 3, 0, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel0), (0, None));
    let kills0: Vec<String> = fixture.server.events().snapshot()[ev_before_c0..]
        .iter()
        .filter(|(_, s)| s.starts_with("Q:KILL QUERY "))
        .map(|(_, s)| s.clone())
        .collect();
    assert_eq!(kills0, vec![format!("Q:KILL QUERY {cid0}")]);

    let b0_g2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 4, 0, 2, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&b0_g2), (0, None));

    let ev_before_stale = fixture.server.events().len();
    let (sc_st, sc_msg) = decode_response_status(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 5, 0, 1, None, None),
            )
            .unwrap(),
    );
    assert_ne!(sc_st, 0);
    assert!(
        sc_msg
            .unwrap_or_default()
            .contains("stale lease generation")
    );
    assert!(
        !fixture.server.events().snapshot()[ev_before_stale..]
            .iter()
            .any(|(_, s)| s.starts_with("Q:KILL QUERY ")),
        "stale Cancel must not issue KILL QUERY"
    );

    let ev_before_c1 = fixture.server.events().len();
    let cancel1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Cancel, 6, 1, 1, None, None),
        )
        .unwrap();
    assert_eq!(decode_response_status(&cancel1), (0, None));
    let kills1: Vec<String> = fixture.server.events().snapshot()[ev_before_c1..]
        .iter()
        .filter(|(_, s)| s.starts_with("Q:KILL QUERY "))
        .map(|(_, s)| s.clone())
        .collect();
    assert_eq!(kills1, vec![format!("Q:KILL QUERY {cid1}")]);
}
