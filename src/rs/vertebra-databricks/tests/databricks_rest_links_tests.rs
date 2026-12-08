mod common;

use std::io::{Cursor, Write as _};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use _databricks::arrow_rows::arrow_streams_to_rows;
use _databricks::codec::{DatabricksCellValue, DatabricksQueryOptions, ResultDisposition};
use _databricks::rest_client::{RestClientConfig, RestStatementClient};
use _databricks::rest_models::DEFAULT_WAIT_TIMEOUT_SECS;
use _databricks::rest_results::{RestArrowShmOutcome, RestExecutionOutcome};
use _databricks::token::TokenSource;
use arrow_array::{Int64Array, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use lz4_flex::frame::FrameEncoder;
use serde_json::json;
use url::Url;
use vertebra_db::arrow_shm::ShmArrowFrameHeader;

use common::{MockResponse, spawn_loopback, spawn_loopback_async};

fn make_config(addr: std::net::SocketAddr) -> RestClientConfig {
    RestClientConfig {
        base_url: Url::parse(&format!("http://{addr}")).expect("base url"),
        warehouse_id: "wh-links-1".to_string(),
        default_catalog: None,
        default_schema: None,
        default_wait_timeout_secs: DEFAULT_WAIT_TIMEOUT_SECS,
        default_query_timeout_ms: None,
        default_disposition: ResultDisposition::ExternalLinks,
        ca_pem: None,
        user_agent: "vertebra-databricks-test/0.1".to_string(),
    }
}

fn make_int64_ipc(values: Vec<i64>) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(values))],
    )
    .expect("batch");
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).expect("writer");
    writer.write(&batch).expect("write");
    writer.finish().expect("finish");
    writer.into_inner().expect("inner")
}

fn compress_lz4(raw: &[u8]) -> Vec<u8> {
    let mut enc = FrameEncoder::new(Vec::new());
    enc.write_all(raw).expect("lz4 write");
    enc.finish().expect("lz4 finish")
}

#[tokio::test]
async fn multi_chunk_lz4_links_stream_concurrently_without_authorization() {
    let blob0 = Arc::new(compress_lz4(&make_int64_ipc(vec![1, 2])));
    let blob1 = Arc::new(compress_lz4(&make_int64_ipc(vec![3, 4])));
    let blob2 = Arc::new(compress_lz4(&make_int64_ipc(vec![5, 6])));
    let blob3 = Arc::new(compress_lz4(&make_int64_ipc(vec![7, 8])));

    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));

    let b0 = Arc::clone(&blob0);
    let b1 = Arc::clone(&blob1);
    let b2 = Arc::clone(&blob2);
    let b3 = Arc::clone(&blob3);
    let inf = Arc::clone(&in_flight);
    let max_inf = Arc::clone(&max_in_flight);

    let (storage_addr, storage_log) =
        spawn_loopback_async(move |_method, path, _headers, _body| {
            let b0 = Arc::clone(&b0);
            let b1 = Arc::clone(&b1);
            let b2 = Arc::clone(&b2);
            let b3 = Arc::clone(&b3);
            let inf = Arc::clone(&inf);
            let max_inf = Arc::clone(&max_inf);
            async move {
                let cur = inf.fetch_add(1, Ordering::SeqCst) + 1;
                max_inf.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(25)).await;
                inf.fetch_sub(1, Ordering::SeqCst);

                let data: &[u8] = match path.as_str() {
                    "/blob/0" => &b0,
                    "/blob/1" => &b1,
                    "/blob/2" => &b2,
                    "/blob/3" => &b3,
                    _ => return MockResponse::bytes(404, "text/plain", "missing"),
                };
                MockResponse::bytes(200, "application/octet-stream", data.to_vec())
            }
        })
        .await;

    let storage_base = format!("http://{storage_addr}");
    let storage_base_api = storage_base.clone();
    let (api_addr, _api_log) = spawn_loopback(move |method, path, _headers, _body| {
        if method == "POST" && path == "/api/2.0/sql/statements" {
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-links-4",
                    "status": { "state": "SUCCEEDED" },
                    "manifest": {
                        "format": "ARROW_STREAM",
                        "result_compression": "LZ4_FRAME",
                        "total_row_count": 8,
                        "total_chunk_count": 2,
                        "schema": {
                            "column_count": 1,
                            "columns": [{ "name": "n", "type_name": "LONG", "position": 0 }]
                        }
                    },
                    "result": {
                        "chunk_index": 0,
                        "external_links": [
                            { "external_link": format!("{storage_base_api}/blob/0"), "chunk_index": 0, "row_count": 2 },
                            { "external_link": format!("{storage_base_api}/blob/1"), "chunk_index": 0, "row_count": 2 }
                        ],
                        "next_chunk_index": 1,
                        "next_chunk_internal_link": "/api/2.0/sql/statements/stmt-links-4/result/chunks/1"
                    }
                }),
            );
        }
        if method == "GET" && path == "/api/2.0/sql/statements/stmt-links-4/result/chunks/1" {
            return MockResponse::json(
                200,
                json!({
                    "chunk_index": 1,
                    "external_links": [
                        { "external_link": format!("{storage_base_api}/blob/2"), "chunk_index": 1, "row_count": 2 },
                        { "external_link": format!("{storage_base_api}/blob/3"), "chunk_index": 1, "row_count": 2 }
                    ]
                }),
            );
        }
        MockResponse::json(404, json!({}))
    })
    .await;

    let client = RestStatementClient::new(
        make_config(api_addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let raw_outcome = client
        .execute_raw(
            "SELECT n FROM t",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("execute_raw");
    let RestExecutionOutcome::ArrowStreams { metadata, streams } = raw_outcome else {
        panic!("expected ArrowStreams");
    };
    assert_eq!(metadata.total_rows, 8);
    assert_eq!(streams.len(), 4);
    let (_cols, rows) = arrow_streams_to_rows(&streams).expect("decode rows");
    let ints: Vec<i64> = rows
        .iter()
        .map(|r| match r[0] {
            DatabricksCellValue::Int64(v) => v,
            ref other => panic!("expected Int64, got {other:?}"),
        })
        .collect();
    assert_eq!(ints, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    assert!(
        max_in_flight.load(Ordering::SeqCst) >= 2,
        "expected concurrent prefetch across links"
    );

    let shm_outcome = client
        .execute_arrow_shm_raw(
            "SELECT n FROM t",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("execute_arrow_shm_raw");
    let RestArrowShmOutcome::Shm {
        shm_name,
        byte_len,
        row_count,
        region,
        ..
    } = shm_outcome
    else {
        panic!("expected Shm");
    };
    assert!(shm_name.starts_with("/vtb-dbx-"));
    assert_eq!(row_count, 8);
    // SAFETY: Test has exclusive immutable access to the finalized SHM region.
    let slice = unsafe { region.as_slice() };
    let hdr = ShmArrowFrameHeader::from_slice(&slice[..16]).expect("header");
    assert_eq!(hdr.byte_len as usize, byte_len);
    let reader =
        StreamReader::try_new(Cursor::new(&slice[16..16 + byte_len]), None).expect("reader");
    let mut shm_vals = Vec::new();
    for batch_res in reader {
        let batch = batch_res.expect("batch");
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array");
        for i in 0..col.len() {
            shm_vals.push(col.value(i));
        }
    }
    assert_eq!(shm_vals, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    drop(region);

    for req in storage_log.snapshot() {
        assert!(
            !req.headers.contains_key("authorization"),
            "storage request leaked Authorization header: {:?}",
            req.headers
        );
    }
}

#[tokio::test]
async fn redirect_and_link_headers_never_send_authorization() {
    let raw_ipc = Arc::new(make_int64_ipc(vec![11, 22]));
    let raw_ipc_storage = Arc::clone(&raw_ipc);

    let (storage_addr, storage_log) = spawn_loopback(move |_method, path, _headers, _body| {
        if path == "/hop1" {
            return MockResponse::redirect(302, "/hop2");
        }
        if path == "/hop2" {
            return MockResponse::bytes(200, "application/octet-stream", raw_ipc_storage.to_vec());
        }
        MockResponse::bytes(404, "text/plain", "not found")
    })
    .await;

    let hop1_url = format!("http://{storage_addr}/hop1");
    let (api_addr, _api_log) = spawn_loopback(move |_method, _path, _headers, _body| {
        MockResponse::json(
            200,
            json!({
                "statement_id": "stmt-redir",
                "status": { "state": "SUCCEEDED" },
                "manifest": {
                    "format": "ARROW_STREAM",
                    "total_row_count": 2,
                    "schema": { "column_count": 1, "columns": [{ "name": "n", "type_name": "LONG", "position": 0 }] }
                },
                "result": {
                    "chunk_index": 0,
                    "external_links": [{
                        "external_link": hop1_url,
                        "chunk_index": 0,
                        "http_headers": {
                            "Authorization": "Bearer leaked_from_link_headers",
                            "x-custom-storage": "keep-me"
                        }
                    }]
                }
            }),
        )
    })
    .await;

    let client = RestStatementClient::new(
        make_config(api_addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let outcome = client
        .execute_raw("SELECT 1", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("redirect download");
    let RestExecutionOutcome::ArrowStreams { streams, .. } = outcome else {
        panic!("expected ArrowStreams");
    };
    assert_eq!(streams.len(), 1);
    assert_eq!(streams[0].as_ref(), raw_ipc.as_slice());

    let reqs = storage_log.snapshot();
    assert_eq!(reqs.len(), 2);
    for req in &reqs {
        assert!(!req.headers.contains_key("authorization"));
        assert_eq!(
            req.headers.get("x-custom-storage").map(String::as_str),
            Some("keep-me")
        );
    }
}

#[tokio::test]
async fn expired_403_link_refetches_chunk_once_and_succeeds() {
    let raw_ipc = Arc::new(make_int64_ipc(vec![99]));
    let raw_ipc_storage = Arc::clone(&raw_ipc);

    let (storage_addr, _storage_log) = spawn_loopback(move |_method, path, _headers, _body| {
        if path == "/expired" {
            return MockResponse::bytes(403, "text/plain", "Signature expired");
        }
        if path == "/refreshed" {
            return MockResponse::bytes(200, "application/octet-stream", raw_ipc_storage.to_vec());
        }
        MockResponse::bytes(404, "text/plain", "missing")
    })
    .await;

    let expired_url = format!("http://{storage_addr}/expired");
    let refreshed_url = format!("http://{storage_addr}/refreshed");
    let (api_addr, api_log) = spawn_loopback(move |method, path, _headers, _body| {
        if method == "POST" && path == "/api/2.0/sql/statements" {
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-exp",
                    "status": { "state": "SUCCEEDED" },
                    "manifest": {
                        "format": "ARROW_STREAM",
                        "total_row_count": 1,
                        "schema": { "column_count": 1, "columns": [{ "name": "n", "type_name": "LONG", "position": 0 }] }
                    },
                    "result": {
                        "chunk_index": 0,
                        "external_links": [{ "external_link": expired_url, "chunk_index": 0 }]
                    }
                }),
            );
        }
        if method == "GET" && path == "/api/2.0/sql/statements/stmt-exp/result/chunks/0" {
            return MockResponse::json(
                200,
                json!({
                    "chunk_index": 0,
                    "external_links": [{ "external_link": refreshed_url, "chunk_index": 0 }]
                }),
            );
        }
        MockResponse::json(404, json!({}))
    })
    .await;

    let client = RestStatementClient::new(
        make_config(api_addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let outcome = client
        .execute_raw("SELECT 99", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("refetch succeeds");
    let RestExecutionOutcome::ArrowStreams { streams, .. } = outcome else {
        panic!("expected ArrowStreams");
    };
    assert_eq!(streams[0].as_ref(), raw_ipc.as_slice());
    let chunk_refetches = api_log
        .snapshot()
        .iter()
        .filter(|r| r.method == "GET" && r.path.ends_with("/result/chunks/0"))
        .count();
    assert_eq!(chunk_refetches, 1);
}

#[tokio::test]
async fn storage_500_error_redacts_signature_and_bearer() {
    let (storage_addr, _storage_log) = spawn_loopback(move |_method, _path, _headers, _body| {
        MockResponse::bytes(
            500,
            "text/plain",
            "storage failed with Bearer top_secret_tok",
        )
    })
    .await;

    let bad_url = format!("http://{storage_addr}/chunk?X-Amz-Signature=deadbeefsig&part=1");
    let (api_addr, _api_log) = spawn_loopback(move |_method, _path, _headers, _body| {
        MockResponse::json(
            200,
            json!({
                "statement_id": "stmt-500",
                "status": { "state": "SUCCEEDED" },
                "manifest": {
                    "format": "ARROW_STREAM",
                    "schema": { "column_count": 1, "columns": [{ "name": "n", "type_name": "LONG", "position": 0 }] }
                },
                "result": {
                    "chunk_index": 0,
                    "external_links": [{ "external_link": bad_url, "chunk_index": 0 }]
                }
            }),
        )
    })
    .await;

    let client = RestStatementClient::new(
        make_config(api_addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let err = client
        .execute_raw("SELECT 1", &DatabricksQueryOptions::default(), &active)
        .await
        .expect_err("storage 500 must fail");
    let text = err.to_string();
    assert!(!text.contains("deadbeefsig"), "leaked signature: {text}");
    assert!(!text.contains("top_secret_tok"), "leaked bearer: {text}");
    assert!(text.contains("X-Amz-Signature=[REDACTED]"));
    assert!(text.contains("Bearer [REDACTED]"));
}

#[tokio::test]
async fn inline_json_array_decodes_rows_and_preserves_zero_row_schema() {
    let (api_addr, _api_log) = spawn_loopback(move |method, path, _headers, body| {
        if method == "POST" && path == "/api/2.0/sql/statements" {
            let req: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
            if req["statement"] == "SELECT empty" {
                return MockResponse::json(
                    200,
                    json!({
                        "statement_id": "stmt-empty-inline",
                        "status": { "state": "SUCCEEDED" },
                        "manifest": {
                            "format": "JSON_ARRAY",
                            "total_row_count": 0,
                            "schema": {
                                "column_count": 2,
                                "columns": [
                                    { "name": "id", "type_name": "INT", "position": 0 },
                                    { "name": "label", "type_name": "STRING", "position": 1 }
                                ]
                            }
                        },
                        "result": { "chunk_index": 0, "data_array": [] }
                    }),
                );
            }
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-inline-rows",
                    "status": { "state": "SUCCEEDED" },
                    "manifest": {
                        "format": "JSON_ARRAY",
                        "total_row_count": 2,
                        "schema": {
                            "column_count": 2,
                            "columns": [
                                { "name": "id", "type_name": "INT", "position": 0 },
                                { "name": "label", "type_name": "STRING", "position": 1 }
                            ]
                        }
                    },
                    "result": {
                        "chunk_index": 0,
                        "data_array": [["1", "alpha"]],
                        "next_chunk_index": 1
                    }
                }),
            );
        }
        if method == "GET" && path == "/api/2.0/sql/statements/stmt-inline-rows/result/chunks/1" {
            return MockResponse::json(
                200,
                json!({
                    "chunk_index": 1,
                    "data_array": [["2", null]]
                }),
            );
        }
        MockResponse::json(404, json!({}))
    })
    .await;

    let client = RestStatementClient::new(
        make_config(api_addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));
    let opts = DatabricksQueryOptions {
        disposition: Some(ResultDisposition::Inline),
        ..Default::default()
    };

    let outcome = client
        .execute_raw("SELECT id, label FROM t", &opts, &active)
        .await
        .expect("inline rows");
    let RestExecutionOutcome::InlineRows { metadata, rows } = outcome else {
        panic!("expected InlineRows");
    };
    assert_eq!(metadata.schema.len(), 2);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0],
        vec![
            DatabricksCellValue::Int64(1),
            DatabricksCellValue::String("alpha".into())
        ]
    );
    assert_eq!(
        rows[1],
        vec![DatabricksCellValue::Int64(2), DatabricksCellValue::Null]
    );

    let empty_outcome = client
        .execute_raw("SELECT empty", &opts, &active)
        .await
        .expect("empty inline");
    let RestExecutionOutcome::InlineRows { metadata, rows } = empty_outcome else {
        panic!("expected InlineRows");
    };
    assert_eq!(metadata.schema.len(), 2);
    assert_eq!(metadata.schema[0].name, "id");
    assert_eq!(metadata.schema[1].name, "label");
    assert!(rows.is_empty());
}

#[tokio::test]
async fn manifest_without_compression_returns_raw_ipc_and_excess_redirects_fail() {
    let raw_ipc = Arc::new(make_int64_ipc(vec![5, 10]));
    let raw_ipc_storage = Arc::clone(&raw_ipc);

    let (storage_addr, _storage_log) = spawn_loopback(move |_method, path, _headers, _body| {
        if path == "/raw" {
            return MockResponse::bytes(200, "application/octet-stream", raw_ipc_storage.to_vec());
        }
        if let Some(step) = path.strip_prefix("/loop/") {
            let next: usize = step.parse().unwrap_or(0) + 1;
            return MockResponse::redirect(302, &format!("/loop/{next}"));
        }
        MockResponse::bytes(404, "text/plain", "missing")
    })
    .await;

    let raw_url = format!("http://{storage_addr}/raw");
    let loop_url = format!("http://{storage_addr}/loop/0");
    let (api_addr, _api_log) = spawn_loopback(move |_method, _path, _headers, body| {
        let req: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        let link = if req["statement"] == "SELECT raw" {
            raw_url.clone()
        } else {
            loop_url.clone()
        };
        MockResponse::json(
            200,
            json!({
                "statement_id": "stmt-raw",
                "status": { "state": "SUCCEEDED" },
                "manifest": {
                    "format": "ARROW_STREAM",
                    "total_row_count": 2,
                    "schema": { "column_count": 1, "columns": [{ "name": "n", "type_name": "LONG", "position": 0 }] }
                },
                "result": {
                    "chunk_index": 0,
                    "external_links": [{ "external_link": link, "chunk_index": 0 }]
                }
            }),
        )
    })
    .await;

    let client = RestStatementClient::new(
        make_config(api_addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let outcome = client
        .execute_raw("SELECT raw", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("uncompressed raw IPC");
    let RestExecutionOutcome::ArrowStreams { metadata, streams } = outcome else {
        panic!("expected ArrowStreams");
    };
    assert_eq!(metadata.compression, None);
    assert_eq!(streams.len(), 1);
    assert_eq!(streams[0].as_ref(), raw_ipc.as_slice());

    let err = client
        .execute_raw("SELECT loop", &DatabricksQueryOptions::default(), &active)
        .await
        .expect_err("excessive redirects must fail");
    assert!(matches!(err, _databricks::errors::DatabricksError::Http(_)));
}
