//! Offline loopback query, golden multi-type SELECT, zero-row Arrow, dynamic LRU, transaction,
//! error 2762, and `ATTENTION` cancellation scenarios.

use std::sync::Arc;
use std::time::Duration;

use _sybase::client::SybaseClient;
use _sybase::codecs::{SybaseCellValue, SybaseDecimal, SybaseTypeId};
use _sybase::config::{SybaseClientConfig, SybasePasswordEncryption};
use _sybase::errors::SybaseErrorKind;
use _sybase::params::SybaseParam;
use _sybase::tds::login::TDS_LOG_SUCCEED;
use _sybase::tds::packet::{
    DEFAULT_MAX_MESSAGE_BYTES, PacketType, TDS_INITIAL_PACKET_SIZE, TdsPacketStream,
    write_tds_message,
};
use _sybase::tds::requests::TDS_TOKEN_LANGUAGE;
use _sybase::tds::tokens::DoneStatus;
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use chrono::{NaiveDate, NaiveTime};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow;
use vertebra_db::arrow_shm::ArrowIpcDelivery;

use super::server::{GOLDEN_SELECT_SQL, LoopbackConfig, LoopbackServer, MockAuthMode};

fn plain_cfg(port: u16, cache_cap: usize) -> SybaseClientConfig {
    SybaseClientConfig {
        host: "127.0.0.1".to_string(),
        port,
        database: "master".to_string(),
        password_encryption: SybasePasswordEncryption::Disabled,
        statement_cache_capacity: cache_cap,
        ..SybaseClientConfig::default()
    }
}

#[tokio::test]
async fn golden_multi_type_select_decodes_all_nine_values() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Plain,
        ..LoopbackConfig::default()
    })
    .await;

    let client = SybaseClient::new(plain_cfg(srv.port(), 8)).expect("client");
    let res = client
        .execute_statement(GOLDEN_SELECT_SQL, &[])
        .await
        .expect("golden select");
    assert_eq!(res.columns.len(), 9);
    assert_eq!(res.rows.len(), 1);

    let expected_dt = NaiveDate::from_ymd_opt(2026, 12, 5)
        .unwrap()
        .and_hms_micro_opt(12, 34, 56, 789_012)
        .unwrap();
    let expected_t = NaiveTime::from_hms_micro_opt(12, 34, 56, 123_456).unwrap();

    assert_eq!(
        res.rows[0],
        vec![
            SybaseCellValue::Int64(7),
            SybaseCellValue::Decimal(SybaseDecimal::new(-1234, 10, 2).unwrap()),
            SybaseCellValue::Decimal(SybaseDecimal::new(-10_000, 19, 4).unwrap()),
            SybaseCellValue::String("hé".to_string()),
            SybaseCellValue::String("x".to_string()),
            SybaseCellValue::DateTime(expected_dt),
            SybaseCellValue::Time(expected_t),
            SybaseCellValue::Null,
            SybaseCellValue::Bool(true),
        ]
    );

    client.close().await.expect("close");
}

#[tokio::test]
async fn zero_row_select_to_arrow_and_stream_arrow_preserve_explicit_schema() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Plain,
        ..LoopbackConfig::default()
    })
    .await;

    let client = SybaseClient::new(plain_cfg(srv.port(), 8)).expect("client");

    for part in [
        client
            .select_to_arrow("SELECT id, label, amount FROM items WHERE 1 = 0", &[], 0)
            .await
            .expect("select_to_arrow"),
        client
            .stream_arrow_batches(
                "SELECT id, label, amount FROM items WHERE 1 = 0",
                &[],
                64,
                0,
            )
            .await
            .expect("stream_arrow_batches"),
    ] {
        let ArrowIpcDelivery::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } = part
        else {
            panic!("threshold_rows=0 must always use shared memory");
        };
        assert!(shm_name.starts_with("/vtb-sy-"));
        assert_eq!(row_count, 0);
        // SAFETY: `region` was finalized and remains owned for this slice read.
        let bytes = unsafe { &region.as_slice()[..16 + byte_len] };
        let decoded = decode_arrow_ipc_or_vtbarrow(bytes).expect("decode vtbarrow");
        let schema = decoded.schema();
        let batches: Vec<RecordBatch> = decoded.map(|r| r.expect("batch")).collect();
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(schema.field(1).name(), "label");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(2).name(), "amount");
        assert_eq!(schema.field(2).data_type(), &DataType::Decimal128(19, 4));
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 0);
    }

    client.close().await.expect("close");
}

#[tokio::test]
async fn dynamic_lru_prepares_reuses_deallocates_on_eviction_and_resets_on_use_database() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Plain,
        ..LoopbackConfig::default()
    })
    .await;

    let client = SybaseClient::new(plain_cfg(srv.port(), 1)).expect("client");
    let _ = client
        .execute_statement("SELECT ? + 1", &[SybaseParam::Int64(1)])
        .await
        .expect("q1 first");
    let _ = client
        .execute_statement("SELECT ? + 1", &[SybaseParam::Int64(2)])
        .await
        .expect("q1 second");
    let _ = client
        .execute_statement("SELECT ? + 2", &[SybaseParam::Int64(3)])
        .await
        .expect("q2 evicts q1");

    client
        .use_database("reporting")
        .await
        .expect("use_database");
    let _ = client
        .execute_statement("SELECT ? + 2", &[SybaseParam::Int64(4)])
        .await
        .expect("re-prepares after use_database");

    let ops: Vec<String> = srv
        .recorded_batches()
        .into_iter()
        .filter(|s| {
            s.starts_with("PREPARE:")
                || s.starts_with("EXEC:")
                || s.starts_with("DEALLOC:")
                || s.starts_with("LANG:USE ")
        })
        .collect();
    assert_eq!(
        ops,
        vec![
            "PREPARE:vtb_d1",
            "EXEC:vtb_d1",
            "EXEC:vtb_d1",
            "DEALLOC:vtb_d1",
            "PREPARE:vtb_d2",
            "EXEC:vtb_d2",
            "LANG:USE [reporting]",
            "PREPARE:vtb_d3",
            "EXEC:vtb_d3",
        ]
    );

    client.close().await.expect("close");
}

#[tokio::test]
async fn transactions_and_chained_ddl_error_2762() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Plain,
        chained_ddl_error: true,
        ..LoopbackConfig::default()
    })
    .await;

    let client = SybaseClient::new(plain_cfg(srv.port(), 8)).expect("client");
    client.begin(None).await.expect("begin");
    assert!(client.in_transaction());
    client.savepoint("sp_1").await.expect("savepoint");
    client
        .rollback_to_savepoint("sp_1")
        .await
        .expect("rollback_to_savepoint");
    client.commit().await.expect("commit");
    assert!(!client.in_transaction());

    client.begin(None).await.expect("begin 2");
    let ddl_err = client
        .execute_statement("CREATE TABLE t (id INT)", &[])
        .await
        .unwrap_err();
    assert_eq!(ddl_err.kind, SybaseErrorKind::Operational);
    assert_eq!(ddl_err.vendor_code, Some(2762));
    assert!(ddl_err.message.contains("SET CHAINED OFF"));

    client.rollback().await.expect("rollback");
    assert!(!client.in_transaction());

    let recorded = srv.recorded_batches();
    assert!(recorded.iter().any(|s| s == "LANG:BEGIN TRANSACTION"));
    assert!(recorded.iter().any(|s| s == "LANG:SAVE TRANSACTION sp_1"));
    assert!(
        recorded
            .iter()
            .any(|s| s == "LANG:ROLLBACK TRANSACTION sp_1")
    );
    assert!(recorded.iter().any(|s| s == "LANG:COMMIT TRANSACTION"));
    assert!(recorded.iter().any(|s| s == "LANG:ROLLBACK TRANSACTION"));

    client.close().await.expect("close");
}

#[tokio::test]
async fn attention_cancels_delayed_query_and_allows_next_select_one() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Plain,
        delay_query_ms: 5_000,
        ..LoopbackConfig::default()
    })
    .await;

    let client = Arc::new(SybaseClient::new(plain_cfg(srv.port(), 8)).expect("client"));
    client.connect().await.expect("connect");

    let cancel_client = Arc::clone(&client);
    let cancel_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel_client.cancel();
    });

    let err = client
        .execute_statement("WAITFOR DELAY '00:00:05'", &[])
        .await
        .unwrap_err();
    assert_eq!(err.kind, SybaseErrorKind::QueryCancelled);
    assert_eq!(err.sqlstate.as_deref(), Some("57014"));
    assert!(!err.is_transient);

    let _ = cancel_task.await;

    let next = client
        .execute_statement("SELECT 1", &[])
        .await
        .expect("follow-up SELECT 1 succeeds after ATTENTION");
    assert_eq!(next.rows, vec![vec![SybaseCellValue::Int64(1)]]);

    let recorded = srv.recorded_batches();
    assert!(recorded.iter().any(|s| s == "ATTENTION"));

    client.close().await.expect("close");
}

struct MixedCaseLoopbackServer {
    port: u16,
    task: JoinHandle<()>,
}

impl Drop for MixedCaseLoopbackServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn push_u8_str(buf: &mut Vec<u8>, value: &str) {
    buf.push(value.len() as u8);
    buf.extend_from_slice(value.as_bytes());
}

fn push_done_tok(buf: &mut Vec<u8>, status: u16, count: i32) {
    buf.push(0xFD);
    buf.extend_from_slice(&status.to_le_bytes());
    buf.extend_from_slice(&0_u16.to_le_bytes());
    buf.extend_from_slice(&count.to_le_bytes());
}

fn build_plain_login_ack_reply() -> Vec<u8> {
    let mut reply = Vec::new();
    for (env_type, new_val, old_val) in [(1_u8, "master", ""), (4_u8, "4096", "512")] {
        let mut body = Vec::new();
        body.push(env_type);
        push_u8_str(&mut body, new_val);
        push_u8_str(&mut body, old_val);
        reply.push(0xE3);
        reply.extend_from_slice(&(body.len() as u16).to_le_bytes());
        reply.extend_from_slice(&body);
    }

    let mut ack = Vec::new();
    ack.push(TDS_LOG_SUCCEED);
    ack.extend_from_slice(&[5, 0, 0, 0]);
    ack.push(3);
    ack.extend_from_slice(b"ASE");
    ack.extend_from_slice(&[16, 0, 0, 0]);
    reply.push(0xAD);
    reply.extend_from_slice(&(ack.len() as u16).to_le_bytes());
    reply.extend_from_slice(&ack);

    reply.push(0xE2);
    reply.extend_from_slice(&4_u16.to_le_bytes());
    reply.extend_from_slice(&[1, 1, 0xFF, 2]);
    push_done_tok(&mut reply, 0, 0);
    reply
}

fn build_mixed_case_select_reply() -> Vec<u8> {
    let mut fmt2 = Vec::new();
    fmt2.extend_from_slice(&3_u16.to_le_bytes());
    for (label, name) in [
        ("USER_ID", "USER_ID"),
        ("DisplayName", "DisplayName"),
        ("TotalCount", "RAW_COL"),
    ] {
        push_u8_str(&mut fmt2, label);
        push_u8_str(&mut fmt2, "");
        push_u8_str(&mut fmt2, "");
        push_u8_str(&mut fmt2, "");
        push_u8_str(&mut fmt2, name);
        fmt2.extend_from_slice(&0_u32.to_le_bytes());
        fmt2.extend_from_slice(&0_u32.to_le_bytes());
        fmt2.push(SybaseTypeId::Int4 as u8);
        fmt2.push(0);
    }

    let mut reply = Vec::new();
    reply.push(0x61);
    reply.extend_from_slice(&(fmt2.len() as u32).to_le_bytes());
    reply.extend_from_slice(&fmt2);
    reply.push(0xD1);
    reply.extend_from_slice(&1_i32.to_le_bytes());
    reply.extend_from_slice(&2_i32.to_le_bytes());
    reply.extend_from_slice(&3_i32.to_le_bytes());
    push_done_tok(&mut reply, DoneStatus::COUNT, 1);
    reply
}

async fn start_mixed_case_loopback_server() -> MixedCaseLoopbackServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let _ = stream.set_nodelay(true);
            tokio::spawn(async move {
                let mut pkt = TdsPacketStream::new();
                let Ok((PacketType::Login, _, _)) = pkt
                    .read_full_message(&mut stream, DEFAULT_MAX_MESSAGE_BYTES)
                    .await
                else {
                    return;
                };
                if write_tds_message(
                    &mut stream,
                    PacketType::Reply,
                    &build_plain_login_ack_reply(),
                    TDS_INITIAL_PACKET_SIZE,
                )
                .await
                .is_err()
                {
                    return;
                }
                while let Ok((_, _, body)) = pkt
                    .read_full_message(&mut stream, DEFAULT_MAX_MESSAGE_BYTES)
                    .await
                {
                    if body.is_empty() || body[0] != TDS_TOKEN_LANGUAGE {
                        continue;
                    }
                    let sql = if body.len() > 6 {
                        String::from_utf8_lossy(&body[6..]).into_owned()
                    } else {
                        String::new()
                    };
                    let reply = if sql.starts_with("SET CHAINED OFF") {
                        let mut d = Vec::new();
                        push_done_tok(&mut d, 0, 0);
                        d
                    } else {
                        build_mixed_case_select_reply()
                    };
                    if write_tds_message(&mut stream, PacketType::Reply, &reply, 4096)
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
        }
    });
    MixedCaseLoopbackServer { port, task }
}

#[tokio::test]
async fn lowercase_column_names_controls_query_result_and_arrow_schema() {
    let srv = start_mixed_case_loopback_server().await;

    for (flag, expected_labels, expected_raw_name) in [
        (
            false,
            vec!["USER_ID", "DisplayName", "TotalCount"],
            "RAW_COL",
        ),
        (
            true,
            vec!["user_id", "displayname", "totalcount"],
            "raw_col",
        ),
    ] {
        let dsn = format!(
            "sybase://sa@127.0.0.1:{}/master?password_encryption=disabled&enable_lowercase_column_names={flag}",
            srv.port
        );
        let cfg = SybaseClientConfig::from_dsn(&dsn).expect("dsn");
        let client = SybaseClient::new(cfg).expect("client");

        let res = client
            .execute_statement(
                "SELECT USER_ID, DisplayName, RAW_COL AS TotalCount FROM t",
                &[],
            )
            .await
            .expect("query result");
        let labels: Vec<&str> = res.columns.iter().map(|c| c.label.as_str()).collect();
        assert_eq!(labels, expected_labels);
        assert_eq!(res.columns[2].name, expected_raw_name);

        let ArrowIpcDelivery::Shm {
            byte_len,
            row_count,
            region,
            ..
        } = client
            .select_to_arrow(
                "SELECT USER_ID, DisplayName, RAW_COL AS TotalCount FROM t",
                &[],
                0,
            )
            .await
            .expect("select_to_arrow")
        else {
            panic!("threshold_rows=0 must always use shared memory");
        };
        assert_eq!(row_count, 1);
        // SAFETY: `region` was finalized and remains owned for this slice read.
        let bytes = unsafe { &region.as_slice()[..16 + byte_len] };
        let decoded = decode_arrow_ipc_or_vtbarrow(bytes).expect("decode vtbarrow");
        let schema = decoded.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(field_names, expected_labels);

        client.close().await.expect("close");
    }
}
