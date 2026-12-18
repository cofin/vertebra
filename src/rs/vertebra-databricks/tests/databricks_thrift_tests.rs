mod common;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use _databricks::codec::{DatabricksParameter, DatabricksQueryOptions};
use _databricks::errors::DatabricksError;
use _databricks::thrift_client::{DEFAULT_THRIFT_FETCH_ROWS, ThriftClientConfig, ThriftHttpClient};
use _databricks::thrift_decode::TRowSetData;
use _databricks::thrift_proto::{BinaryReader, BinaryWriter, TMessageType, TType, checked_i32_len};
use _databricks::thrift_types::{
    FetchOrientation, THandleIdentifier, TOperationHandle, TSessionHandle, TSparkParameter,
    TStatus, encode_fetch_results_req, encode_fetch_results_req_with_orientation,
};
use _databricks::token::TokenSource;
use url::Url;

use common::{MockResponse, spawn_loopback, spawn_loopback_async};

const CLUSTER_PATH: &str = "/sql/protocolv1/o/99/cluster-7";

fn make_config(addr: SocketAddr) -> ThriftClientConfig {
    ThriftClientConfig {
        endpoint_url: Url::parse(&format!("http://{addr}{CLUSTER_PATH}")).expect("endpoint url"),
        default_catalog: Some("main".to_string()),
        default_schema: Some("default".to_string()),
        default_query_timeout_ms: None,
        fetch_rows_per_rpc: DEFAULT_THRIFT_FETCH_ROWS,
        ca_pem: None,
        user_agent: "vertebra-databricks-thrift-test/0.1".to_string(),
    }
}

fn thrift_ok(body: Vec<u8>) -> MockResponse {
    MockResponse::bytes(200, "application/x-thrift", body)
}

fn write_ok_status(w: &mut BinaryWriter) -> Result<(), DatabricksError> {
    TStatus {
        status_code: 0,
        ..Default::default()
    }
    .write(w)
}

fn write_reply(
    method: &str,
    seq: i32,
    body: impl FnOnce(&mut BinaryWriter) -> Result<(), DatabricksError>,
) -> Vec<u8> {
    let mut w = BinaryWriter::new();
    w.write_message_begin(method, TMessageType::Reply, seq)
        .expect("message begin");
    w.write_field_begin(TType::Struct, 0);
    body(&mut w).expect("write reply body");
    w.write_field_stop();
    w.into_bytes()
}

fn sample_session() -> TSessionHandle {
    TSessionHandle {
        session_id: THandleIdentifier {
            guid: vec![0x01, 0x02, 0x03, 0x04],
            secret: vec![0xaa, 0xbb],
        },
    }
}

fn sample_op() -> TOperationHandle {
    TOperationHandle {
        operation_id: THandleIdentifier {
            guid: vec![0x10, 0x20, 0x30, 0x40],
            secret: vec![0xcc, 0xdd],
        },
        operation_type: 0,
        has_result_set: true,
        modified_row_count: None,
    }
}

fn write_open_session_reply(seq: i32) -> Vec<u8> {
    let session = sample_session();
    write_reply("OpenSession", seq, |w| {
        w.write_field_begin(TType::Struct, 1);
        write_ok_status(w)?;
        w.write_field_begin(TType::Struct, 3);
        session.write(w)?;
        w.write_field_stop();
        Ok(())
    })
}

fn write_status_only_reply(method: &str, seq: i32) -> Vec<u8> {
    write_reply(method, seq, |w| {
        w.write_field_begin(TType::Struct, 1);
        write_ok_status(w)?;
        w.write_field_stop();
        Ok(())
    })
}

fn write_table_schema(w: &mut BinaryWriter, cols: &[(&str, i32)]) -> Result<(), DatabricksError> {
    w.write_field_begin(TType::List, 1);
    w.write_list_begin(TType::Struct, cols.len())?;
    for (idx, (name, type_id)) in cols.iter().enumerate() {
        w.write_field_begin(TType::String, 1);
        w.write_string(name)?;
        w.write_field_begin(TType::Struct, 2);
        w.write_field_begin(TType::List, 1);
        w.write_list_begin(TType::Struct, 1)?;
        w.write_field_begin(TType::Struct, 1);
        w.write_field_begin(TType::I32, 1);
        w.write_i32(*type_id);
        w.write_field_stop();
        w.write_field_stop();
        w.write_field_stop();
        w.write_field_begin(TType::I32, 3);
        w.write_i32((idx + 1) as i32);
        w.write_field_stop();
    }
    w.write_field_stop();
    Ok(())
}

fn read_method_and_seq(body: &[u8]) -> (String, i32) {
    let mut r = BinaryReader::new(body);
    let (method, _, seq) = r.read_message_begin().expect("valid thrift call");
    (method, seq)
}

#[tokio::test]
async fn polls_without_direct_results_and_fetches_metadata() {
    let methods: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let poll_count = Arc::new(AtomicUsize::new(0));
    let methods_bg = Arc::clone(&methods);
    let poll_bg = Arc::clone(&poll_count);

    let (addr, _log) = spawn_loopback(move |http_method, path, headers, body| {
        assert_eq!(http_method, "POST");
        assert_eq!(path, CLUSTER_PATH);
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("application/x-thrift")
        );
        let (method, seq) = read_method_and_seq(&body);
        methods_bg
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(method.clone());

        match method.as_str() {
            "OpenSession" => thrift_ok(write_open_session_reply(seq)),
            "ExecuteStatement" => {
                let op = sample_op();
                thrift_ok(write_reply("ExecuteStatement", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Struct, 2);
                    op.write(w)?;
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "GetOperationStatus" => {
                let n = poll_bg.fetch_add(1, Ordering::SeqCst);
                let state = if n == 0 { 1 } else { 2 };
                thrift_ok(write_reply("GetOperationStatus", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::I32, 2);
                    w.write_i32(state);
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "GetResultSetMetadata" => thrift_ok(write_reply("GetResultSetMetadata", seq, |w| {
                w.write_field_begin(TType::Struct, 1);
                write_ok_status(w)?;
                w.write_field_begin(TType::Struct, 2);
                write_table_schema(w, &[("id", 4)])?;
                w.write_field_stop();
                Ok(())
            })),
            other => thrift_ok(write_status_only_reply(other, seq)),
        }
    })
    .await;

    let client = ThriftHttpClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let op = client
        .run_statement("SELECT 1", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("run_statement");
    assert!(!op.closed_by_server);
    assert!(op.first_page.is_none());
    let meta = op.metadata.expect("metadata");
    assert_eq!(meta.schema.len(), 1);
    assert_eq!(meta.schema[0].name, "id");
    assert_eq!(meta.schema[0].type_name, "LONG");

    let recorded = methods
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!(
        recorded,
        vec![
            "OpenSession",
            "ExecuteStatement",
            "GetOperationStatus",
            "GetOperationStatus",
            "GetResultSetMetadata",
        ]
    );
}

#[tokio::test]
async fn direct_results_with_close_operation_skips_poll_metadata_and_close() {
    let methods: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let methods_bg = Arc::clone(&methods);

    let (addr, _log) = spawn_loopback(move |_http_method, _path, _headers, body| {
        let (method, seq) = read_method_and_seq(&body);
        methods_bg
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(method.clone());

        match method.as_str() {
            "OpenSession" => thrift_ok(write_open_session_reply(seq)),
            "ExecuteStatement" => {
                let op = sample_op();
                thrift_ok(write_reply("ExecuteStatement", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Struct, 2);
                    op.write(w)?;
                    w.write_field_begin(TType::Struct, 1281);
                    w.write_field_begin(TType::Struct, 1);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::I32, 2);
                    w.write_i32(2);
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 2);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Struct, 2);
                    write_table_schema(w, &[("val", 4)])?;
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Bool, 2);
                    w.write_bool(false);
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::List, 3);
                    w.write_list_begin(TType::Struct, 1)?;
                    w.write_field_begin(TType::Struct, 5);
                    w.write_field_begin(TType::List, 1);
                    w.write_list_begin(TType::I64, 1)?;
                    w.write_i64(42);
                    w.write_field_begin(TType::String, 2);
                    w.write_bytes(&[0])?;
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 4);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            other => panic!("unexpected RPC `{other}` when directResults closed operation"),
        }
    })
    .await;

    let client = ThriftHttpClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let op = client
        .run_statement("SELECT 42", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("directResults run_statement");
    assert!(op.closed_by_server);
    let page = op.first_page.expect("first_page populated");
    assert!(!page.has_more_rows);
    assert!(matches!(page.rows, TRowSetData::Columns(_)));

    let recorded = methods
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!(recorded, vec!["OpenSession", "ExecuteStatement"]);
}

#[tokio::test]
async fn reuses_single_session_across_two_statements_and_closes_once() {
    let open_calls = Arc::new(AtomicUsize::new(0));
    let close_session_calls = Arc::new(AtomicUsize::new(0));
    let open_bg = Arc::clone(&open_calls);
    let close_bg = Arc::clone(&close_session_calls);

    let (addr, _log) = spawn_loopback(move |_http_method, _path, _headers, body| {
        let (method, seq) = read_method_and_seq(&body);
        match method.as_str() {
            "OpenSession" => {
                open_bg.fetch_add(1, Ordering::SeqCst);
                thrift_ok(write_open_session_reply(seq))
            }
            "ExecuteStatement" => {
                let op = sample_op();
                thrift_ok(write_reply("ExecuteStatement", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Struct, 2);
                    op.write(w)?;
                    w.write_field_begin(TType::Struct, 1281);
                    w.write_field_begin(TType::Struct, 1);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::I32, 2);
                    w.write_i32(2);
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 4);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "CloseSession" => {
                close_bg.fetch_add(1, Ordering::SeqCst);
                thrift_ok(write_status_only_reply("CloseSession", seq))
            }
            other => thrift_ok(write_status_only_reply(other, seq)),
        }
    })
    .await;

    let client = ThriftHttpClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    client
        .run_statement("SELECT 1", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("stmt 1");
    client
        .run_statement("SELECT 2", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("stmt 2");
    assert_eq!(open_calls.load(Ordering::SeqCst), 1);

    client.close_session().await.expect("first close_session");
    client.close_session().await.expect("second close_session");
    assert_eq!(close_session_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn execute_statement_sends_named_and_positional_spark_parameters_on_field_1288() {
    let captured: Arc<Mutex<Vec<TSparkParameter>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_bg = Arc::clone(&captured);

    let (addr, _log) = spawn_loopback(move |_http_method, _path, _headers, body| {
        let (method, seq) = read_method_and_seq(&body);
        match method.as_str() {
            "OpenSession" => thrift_ok(write_open_session_reply(seq)),
            "ExecuteStatement" => {
                let mut r = BinaryReader::new(&body);
                r.read_message_begin().unwrap();
                assert_eq!(r.read_field_begin().unwrap(), Some((TType::Struct, 1)));
                while let Some((tt, id)) = r.read_field_begin().unwrap() {
                    if id == 1288 && tt == TType::List {
                        let (_elem, len) = r.read_list_begin().unwrap();
                        let mut params = Vec::with_capacity(len);
                        for _ in 0..len {
                            params.push(TSparkParameter::read(&mut r).unwrap());
                        }
                        *captured_bg.lock().unwrap_or_else(PoisonError::into_inner) = params;
                    } else {
                        r.skip_value(tt, 1).unwrap();
                    }
                }

                let op = sample_op();
                thrift_ok(write_reply("ExecuteStatement", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Struct, 2);
                    op.write(w)?;
                    w.write_field_begin(TType::Struct, 1281);
                    w.write_field_begin(TType::Struct, 1);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::I32, 2);
                    w.write_i32(2);
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 4);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            other => thrift_ok(write_status_only_reply(other, seq)),
        }
    })
    .await;

    let client = ThriftHttpClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));
    let opts = DatabricksQueryOptions {
        parameters: vec![
            DatabricksParameter {
                name: Some("user_id".into()),
                value: Some("77".into()),
                param_type: Some("BIGINT".into()),
            },
            DatabricksParameter {
                name: None,
                value: Some("hi".into()),
                param_type: Some("STRING".into()),
            },
        ],
        ..Default::default()
    };

    client
        .run_statement("SELECT :user_id, ?", &opts, &active)
        .await
        .expect("param statement");

    let params = captured
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!(params.len(), 2);
    assert_eq!(params[0].name.as_deref(), Some("user_id"));
    assert_eq!(params[0].ordinal, None);
    assert_eq!(
        params[0]
            .value
            .as_ref()
            .and_then(|v| v.string_value.as_deref()),
        Some("77")
    );
    assert_eq!(params[1].name, None);
    assert_eq!(params[1].ordinal, Some(2));
    assert_eq!(
        params[1]
            .value
            .as_ref()
            .and_then(|v| v.string_value.as_deref()),
        Some("hi")
    );
}

#[tokio::test]
async fn error_status_returns_thrift_sqlstate_and_sends_close_operation() {
    let methods: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let methods_bg = Arc::clone(&methods);

    let (addr, _log) = spawn_loopback(move |_http_method, _path, _headers, body| {
        let (method, seq) = read_method_and_seq(&body);
        methods_bg
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(method.clone());

        match method.as_str() {
            "OpenSession" => thrift_ok(write_open_session_reply(seq)),
            "ExecuteStatement" => {
                let op = sample_op();
                thrift_ok(write_reply("ExecuteStatement", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Struct, 2);
                    op.write(w)?;
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "GetOperationStatus" => thrift_ok(write_reply("GetOperationStatus", seq, |w| {
                w.write_field_begin(TType::Struct, 1);
                TStatus {
                    status_code: 3,
                    sql_state: Some("42P01".into()),
                    error_code: Some(1002),
                    error_message: Some("table missing".into()),
                    ..Default::default()
                }
                .write(w)?;
                w.write_field_stop();
                Ok(())
            })),
            "CloseOperation" => thrift_ok(write_status_only_reply("CloseOperation", seq)),
            other => thrift_ok(write_status_only_reply(other, seq)),
        }
    })
    .await;

    let client = ThriftHttpClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let err = client
        .run_statement(
            "SELECT * FROM nope",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect_err("error status must fail");
    match err {
        DatabricksError::Thrift {
            message,
            sqlstate,
            error_code,
        } => {
            assert_eq!(message, "table missing");
            assert_eq!(sqlstate.as_deref(), Some("42P01"));
            assert_eq!(error_code, Some(1002));
        }
        other => panic!("expected Thrift error, got {other:?}"),
    }

    let recorded = methods
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert!(recorded.contains(&"CloseOperation".to_string()));
}

#[tokio::test]
async fn timeout_sends_cancel_and_close_operation() {
    let methods: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let methods_bg = Arc::clone(&methods);

    let (addr, _log) = spawn_loopback_async(move |_http_method, _path, _headers, body| {
        let methods_bg = Arc::clone(&methods_bg);
        async move {
            let (method, seq) = read_method_and_seq(&body);
            methods_bg
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(method.clone());

            match method.as_str() {
                "OpenSession" => thrift_ok(write_open_session_reply(seq)),
                "ExecuteStatement" => {
                    let op = sample_op();
                    thrift_ok(write_reply("ExecuteStatement", seq, |w| {
                        w.write_field_begin(TType::Struct, 1);
                        write_ok_status(w)?;
                        w.write_field_begin(TType::Struct, 2);
                        op.write(w)?;
                        w.write_field_stop();
                        Ok(())
                    }))
                }
                "GetOperationStatus" => {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    thrift_ok(write_reply("GetOperationStatus", seq, |w| {
                        w.write_field_begin(TType::Struct, 1);
                        write_ok_status(w)?;
                        w.write_field_begin(TType::I32, 2);
                        w.write_i32(1);
                        w.write_field_stop();
                        Ok(())
                    }))
                }
                other => thrift_ok(write_status_only_reply(other, seq)),
            }
        }
    })
    .await;

    let client = ThriftHttpClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));
    let opts = DatabricksQueryOptions {
        query_timeout_ms: Some(120),
        ..Default::default()
    };

    let err = client
        .run_statement("SELECT SLEEP(10)", &opts, &active)
        .await
        .expect_err("must time out");
    assert!(matches!(err, DatabricksError::Timeout(_)));

    let recorded = methods
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert!(recorded.contains(&"CancelOperation".to_string()));
    assert!(recorded.contains(&"CloseOperation".to_string()));
}

#[tokio::test]
async fn unauthorized_401_refreshes_token_once_and_retries() {
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let refresh_cb = Arc::clone(&refresh_calls);
    let token_source = TokenSource::Custom(Arc::new(move |force_refresh: bool| {
        if force_refresh {
            refresh_cb.fetch_add(1, Ordering::SeqCst);
            Ok("fresh-thrift-token-placeholder".to_string())
        } else if refresh_cb.load(Ordering::SeqCst) > 0 {
            Ok("fresh-thrift-token-placeholder".to_string())
        } else {
            Ok("stale-thrift-token-placeholder".to_string())
        }
    }));

    let (addr, log) = spawn_loopback(move |_http_method, _path, headers, body| {
        if headers.get("authorization").map(String::as_str)
            != Some("Bearer fresh-thrift-token-placeholder")
        {
            return MockResponse {
                status: 401,
                headers: vec![(
                    "x-thriftserver-error-message".to_string(),
                    "expired token".to_string(),
                )],
                body: bytes::Bytes::new(),
            };
        }
        let (method, seq) = read_method_and_seq(&body);
        match method.as_str() {
            "OpenSession" => thrift_ok(write_open_session_reply(seq)),
            "ExecuteStatement" => {
                let op = sample_op();
                thrift_ok(write_reply("ExecuteStatement", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Struct, 2);
                    op.write(w)?;
                    w.write_field_begin(TType::Struct, 1281);
                    w.write_field_begin(TType::Struct, 1);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::I32, 2);
                    w.write_i32(2);
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 4);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            other => thrift_ok(write_status_only_reply(other, seq)),
        }
    })
    .await;

    let client = ThriftHttpClient::new(make_config(addr), token_source).expect("client");
    let active = Arc::new(Mutex::new(None));

    client
        .run_statement("SELECT 1", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("succeeds after 401 refresh");
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(log.len(), 3);
}

#[test]
fn checked_i32_len_rejects_lengths_over_i32_max() {
    let over = (i32::MAX as usize) + 1;
    let err = checked_i32_len(over, "list").expect_err("must fail without panicking");
    match err {
        DatabricksError::Codec(msg) => {
            assert_eq!(msg, format!("Thrift list length {over} exceeds i32::MAX"));
        }
        other => panic!("expected Codec error, got {other:?}"),
    }
}

#[test]
fn fetch_results_encodes_orientation_variants() {
    let op = sample_op();
    let cases = [
        (FetchOrientation::Next, 0_i32),
        (FetchOrientation::Prior, 1_i32),
        (FetchOrientation::Relative, 2_i32),
        (FetchOrientation::Absolute, 3_i32),
        (FetchOrientation::First, 4_i32),
    ];

    for (orientation, expected_code) in cases {
        let bytes = encode_fetch_results_req_with_orientation(11, &op, orientation, 250)
            .expect("encode fetch results");
        let mut r = BinaryReader::new(&bytes);
        let (method, msg_type, seq) = r.read_message_begin().unwrap();
        assert_eq!(method, "FetchResults");
        assert_eq!(msg_type, TMessageType::Call);
        assert_eq!(seq, 11);
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::Struct, 1)));

        let mut decoded_op = None;
        let mut decoded_orientation = None;
        let mut decoded_max_rows = None;
        while let Some((tt, id)) = r.read_field_begin().unwrap() {
            match (id, tt) {
                (1, TType::Struct) => decoded_op = Some(TOperationHandle::read(&mut r).unwrap()),
                (2, TType::I32) => decoded_orientation = Some(r.read_i32().unwrap()),
                (3, TType::I64) => decoded_max_rows = Some(r.read_i64().unwrap()),
                _ => r.skip_value(tt, 1).unwrap(),
            }
        }
        assert_eq!(decoded_op, Some(op.clone()));
        assert_eq!(decoded_orientation, Some(expected_code));
        assert_eq!(decoded_max_rows, Some(250));
    }

    let default_bytes = encode_fetch_results_req(11, &op, 250).expect("default fetch");
    let next_bytes =
        encode_fetch_results_req_with_orientation(11, &op, FetchOrientation::Next, 250)
            .expect("next fetch");
    assert_eq!(default_bytes, next_bytes);
}
