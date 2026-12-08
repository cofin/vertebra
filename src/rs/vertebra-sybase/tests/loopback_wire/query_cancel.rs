//! Offline loopback query, golden multi-type SELECT, zero-row Arrow, dynamic LRU, transaction,
//! error 2762, and `ATTENTION` cancellation scenarios.

use std::sync::Arc;
use std::time::Duration;

use _sybase::client::SybaseClient;
use _sybase::codecs::{SybaseCellValue, SybaseDecimal};
use _sybase::config::{SybaseClientConfig, SybasePasswordEncryption};
use _sybase::errors::SybaseErrorKind;
use _sybase::params::SybaseParam;
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use chrono::{NaiveDate, NaiveTime};
use vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow;

use crate::server::{GOLDEN_SELECT_SQL, LoopbackConfig, LoopbackServer, MockAuthMode};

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
            .select_to_arrow("SELECT id, label, amount FROM items WHERE 1 = 0", &[])
            .await
            .expect("select_to_arrow"),
        client
            .stream_arrow_batches("SELECT id, label, amount FROM items WHERE 1 = 0", &[], 64)
            .await
            .expect("stream_arrow_batches"),
    ] {
        let (shm_name, byte_len, row_count, region) = part;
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
