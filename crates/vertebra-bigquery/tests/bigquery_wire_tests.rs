use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc};

use _bigquery::client::{
    ArrowAppendPlan, BigQueryArrowCompression, BigQueryCancelJobResult, BigQueryCellValue,
    BigQueryClient, BigQueryClientConfig, BigQueryError, BigQueryParamValue, BigQueryQueryOptions,
    BigQueryQueryParameter, BigQueryReadResumePolicy, BigQueryReadStreamOptions, BigQueryWriteMode,
    DEFAULT_BIGQUERY_STORAGE_ENDPOINT, DestinationTableRef, MAX_APPEND_ROWS_CHUNK_BYTES,
    parse_tls_profile,
};
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_ipc::CompressionType;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use google_cloud_bigquery::client::Read;
use google_cloud_bigquery::model;
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::error::rpc::{Code as RpcCode, Status as RpcStatus};
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::response::Response as GaxResponse;
use google_cloud_gax::streaming::ResponseStream;
use vertebra_core::TlsProfile;
use vertebra_db::arrow_shm::{ARROW_IPC_EOS_MARKER, ShmArrowFrameHeader};
use vertebra_db::{ArrowStreamSource, ArrowStreamSourceExt, TransportError};

fn build_mock_arrow_ipc_stream(schema_payload: &[u8], batch_payloads: &[(&[u8], i64)]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&build_encapsulated_arrow_frame(1, schema_payload, 0));
    for (body, rows) in batch_payloads {
        out.extend_from_slice(&build_encapsulated_arrow_frame(3, body, *rows));
    }
    out.extend_from_slice(&ARROW_IPC_EOS_MARKER);
    out
}

fn build_encapsulated_arrow_frame(header_type: u8, body: &[u8], row_count: i64) -> Vec<u8> {
    let padded_body_len = (body.len() + 7) & !7;
    let mut fb = vec![0u8; 72];
    let root_offset: u32 = 24;
    fb[0..4].copy_from_slice(&root_offset.to_le_bytes());

    let vtable_pos: usize = 4;
    let vtable_len: u16 = 12;
    let table_len: u16 = 24;
    fb[vtable_pos..vtable_pos + 2].copy_from_slice(&vtable_len.to_le_bytes());
    fb[vtable_pos + 2..vtable_pos + 4].copy_from_slice(&table_len.to_le_bytes());
    fb[vtable_pos + 4..vtable_pos + 6].copy_from_slice(&4u16.to_le_bytes());
    fb[vtable_pos + 6..vtable_pos + 8].copy_from_slice(&6u16.to_le_bytes());
    fb[vtable_pos + 8..vtable_pos + 10].copy_from_slice(&8u16.to_le_bytes());
    fb[vtable_pos + 10..vtable_pos + 12].copy_from_slice(&16u16.to_le_bytes());

    let root = root_offset as usize;
    let vtable_rel: i32 = (root - vtable_pos) as i32;
    fb[root..root + 4].copy_from_slice(&vtable_rel.to_le_bytes());
    fb[root + 6] = header_type;
    fb[root + 16..root + 24].copy_from_slice(&(padded_body_len as i64).to_le_bytes());

    if header_type == 3 {
        let union_loc = root + 8;
        let rb_table = 60usize;
        let rel = (rb_table - union_loc) as u32;
        fb[union_loc..union_loc + 4].copy_from_slice(&rel.to_le_bytes());

        let rb_vtable = 48usize;
        fb[rb_vtable..rb_vtable + 2].copy_from_slice(&6u16.to_le_bytes());
        fb[rb_vtable + 2..rb_vtable + 4].copy_from_slice(&12u16.to_le_bytes());
        fb[rb_vtable + 4..rb_vtable + 6].copy_from_slice(&4u16.to_le_bytes());

        let rb_vtable_rel = (rb_table - rb_vtable) as i32;
        fb[rb_table..rb_table + 4].copy_from_slice(&rb_vtable_rel.to_le_bytes());
        fb[rb_table + 4..rb_table + 12].copy_from_slice(&row_count.to_le_bytes());
    }

    let meta_size = fb.len() as u32;
    let mut frame = Vec::with_capacity(8 + fb.len() + padded_body_len);
    frame.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF]);
    frame.extend_from_slice(&meta_size.to_le_bytes());
    frame.extend_from_slice(&fb);
    frame.extend_from_slice(body);
    frame.resize(8 + fb.len() + padded_body_len, 0);
    frame
}

#[tokio::test]
async fn test_bigquery_rest_fastpath_parameters_and_nested_row_decoding() {
    let captured_requests: Arc<Mutex<Vec<(String, String, Value)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured_requests);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let cap = Arc::clone(&captured_clone);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let cap = Arc::clone(&cap);
                    async move {
                        let method = req.method().to_string();
                        let uri = req.uri().to_string();
                        let body_bytes = req.into_body().collect().await.unwrap().to_bytes();
                        let payload: Value = if body_bytes.is_empty() {
                            json!({})
                        } else {
                            serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}))
                        };
                        cap.lock().await.push((method, uri, payload));

                        let response_json = json!({
                            "jobComplete": true,
                            "jobReference": {
                                "projectId": "analytics-prod",
                                "jobId": "job-fast-1",
                                "location": "US"
                            },
                            "schema": {
                                "fields": [
                                    {"name": "id", "type": "INT64", "mode": "REQUIRED"},
                                    {"name": "tags", "type": "STRING", "mode": "REPEATED"},
                                    {
                                        "name": "meta",
                                        "type": "STRUCT",
                                        "mode": "NULLABLE",
                                        "fields": [
                                            {"name": "score", "type": "FLOAT64", "mode": "NULLABLE"},
                                            {"name": "active", "type": "BOOL", "mode": "NULLABLE"}
                                        ]
                                    },
                                    {"name": "raw_bytes", "type": "BYTES", "mode": "NULLABLE"},
                                    {"name": "payload_json", "type": "JSON", "mode": "NULLABLE"},
                                    {"name": "created_ts", "type": "TIMESTAMP", "mode": "NULLABLE"},
                                    {"name": "amount", "type": "NUMERIC", "mode": "NULLABLE"},
                                    {"name": "opt_null", "type": "STRING", "mode": "NULLABLE"}
                                ]
                            },
                            "rows": [
                                {
                                    "f": [
                                        {"v": "42"},
                                        {"v": [{"v": "alpha"}, {"v": "beta"}]},
                                        {"v": {"f": [{"v": "98.5"}, {"v": "true"}]}},
                                        {"v": "aGVsbG8="},
                                        {"v": "{\"k\":1}"},
                                        {"v": "1700000000123456"},
                                        {"v": "123.45"},
                                        {"v": null}
                                    ]
                                }
                            ],
                            "totalRows": "1",
                            "totalBytesProcessed": "8192",
                            "totalBytesBilled": "10485760",
                            "totalSlotMs": "35",
                            "cacheHit": false
                        });
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(response_json.to_string())))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    let mut labels = HashMap::new();
    labels.insert("env".to_string(), "test".to_string());
    let cfg = BigQueryClientConfig {
        project_id: "analytics-prod".to_string(),
        dataset_id: Some("warehouse".to_string()),
        location: Some("US".to_string()),
        rest_endpoint: format!("http://{addr}"),
        storage_endpoint: DEFAULT_BIGQUERY_STORAGE_ENDPOINT.to_string(),
        maximum_bytes_billed: Some(50_000_000),
        job_timeout_ms: Some(15_000),
        priority: Some("INTERACTIVE".to_string()),
        labels,
        auth_options: HashMap::new(),
        token_cache: None,
        pool_size: 2,
        ca_pem: None,
        tls_profile: TlsProfile::Compatible,
    };

    let client = BigQueryClient::new(cfg).expect("client");
    let params = vec![
        BigQueryQueryParameter::named("id", BigQueryParamValue::Int64(42)),
        BigQueryQueryParameter::named("opt_null", BigQueryParamValue::Null("STRING".to_string())),
        BigQueryQueryParameter::named(
            "tags",
            BigQueryParamValue::Array {
                elem_type: "STRING".to_string(),
                values: vec![
                    BigQueryParamValue::String("alpha".to_string()),
                    BigQueryParamValue::String("beta".to_string()),
                ],
            },
        ),
        BigQueryQueryParameter::named(
            "meta",
            BigQueryParamValue::Struct {
                fields: vec![
                    ("score".to_string(), BigQueryParamValue::Float64(98.5)),
                    ("active".to_string(), BigQueryParamValue::Bool(true)),
                ],
            },
        ),
    ];

    let res = client
        .query("SELECT * FROM events WHERE id = @id", &params, None)
        .await
        .expect("query succeeds");

    assert_eq!(res.columns.len(), 8);
    assert_eq!(res.total_rows, 1);
    assert_eq!(res.total_bytes_processed, 8192);
    assert_eq!(res.total_bytes_billed, 10_485_760);
    assert_eq!(res.slot_ms, 35);
    assert!(!res.cache_hit);
    assert_eq!(res.job_id.as_deref(), Some("job-fast-1"));

    let row = &res.rows[0];
    assert_eq!(row[0], BigQueryCellValue::Int64(42));
    assert_eq!(
        row[1],
        BigQueryCellValue::Array(vec![
            BigQueryCellValue::String("alpha".to_string()),
            BigQueryCellValue::String("beta".to_string()),
        ])
    );
    assert_eq!(
        row[2],
        BigQueryCellValue::Struct(vec![
            ("score".to_string(), BigQueryCellValue::Float64(98.5)),
            ("active".to_string(), BigQueryCellValue::Bool(true)),
        ])
    );
    assert_eq!(row[3], BigQueryCellValue::Bytes(b"hello".to_vec()));
    assert_eq!(row[4], BigQueryCellValue::Json("{\"k\":1}".to_string()));
    assert_eq!(row[5], BigQueryCellValue::Int64(1_700_000_000_123_456));
    assert_eq!(row[6], BigQueryCellValue::String("123.45".to_string()));
    assert_eq!(row[7], BigQueryCellValue::Null);

    let reqs = captured_requests.lock().await;
    assert_eq!(reqs.len(), 1);
    let (method, path, body) = &reqs[0];
    assert_eq!(method, "POST");
    assert_eq!(path, "/bigquery/v2/projects/analytics-prod/queries");
    assert_eq!(body["useLegacySql"], json!(false));
    assert_eq!(body["jobCreationMode"], json!("JOB_CREATION_OPTIONAL"));
    assert_eq!(body["formatOptions"]["useInt64Timestamp"], json!(true));
    assert_eq!(body["maximumBytesBilled"], json!("50000000"));
    assert_eq!(body["timeoutMs"], json!("15000"));
    assert_eq!(
        body["defaultDataset"],
        json!({"projectId": "analytics-prod", "datasetId": "warehouse"})
    );
    let req_id = body["requestId"].as_str().expect("requestId UUID");
    assert_eq!(req_id.len(), 36);

    let qp = body["queryParameters"].as_array().expect("queryParameters");
    assert_eq!(qp[1]["name"], json!("opt_null"));
    assert_eq!(qp[1]["parameterType"]["type"], json!("STRING"));
    assert_eq!(qp[1]["parameterValue"], json!({}));
}

#[tokio::test]
async fn test_bigquery_poll_pagination_dry_run_and_sessions() {
    let poll_counter = Arc::new(AtomicUsize::new(0));
    let poll_counter_clone = Arc::clone(&poll_counter);
    let captured_bodies: Arc<Mutex<Vec<(String, String, Value)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured_bodies);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let poll_counter = Arc::clone(&poll_counter_clone);
            let cap = Arc::clone(&cap_clone);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let poll_counter = Arc::clone(&poll_counter);
                    let cap = Arc::clone(&cap);
                    async move {
                        let method = req.method().to_string();
                        let uri = req.uri().to_string();
                        let body_bytes = req.into_body().collect().await.unwrap().to_bytes();
                        let payload: Value = if body_bytes.is_empty() {
                            json!({})
                        } else {
                            serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}))
                        };
                        cap.lock()
                            .await
                            .push((method.clone(), uri.clone(), payload.clone()));

                        let resp_json = if method == "POST"
                            && uri.ends_with("/jobs")
                            && payload["configuration"]["dryRun"] == json!(true)
                        {
                            json!({
                                "jobReference": {"projectId": "p1", "jobId": "dry-1", "location": "US"},
                                "statistics": {
                                    "totalBytesProcessed": "65536",
                                    "query": {
                                        "totalBytesProcessed": "65536",
                                        "totalBytesBilled": "10485760",
                                        "cacheHit": false,
                                        "referencedTables": [
                                            {"projectId": "p1", "datasetId": "d1", "tableId": "t1"}
                                        ],
                                        "schema": {
                                            "fields": [
                                                {"name": "col_a", "type": "STRING", "mode": "NULLABLE"}
                                            ]
                                        }
                                    }
                                }
                            })
                        } else if method == "POST" && uri.ends_with("/queries") {
                            if payload["createSession"] == json!(true) {
                                json!({
                                    "jobComplete": true,
                                    "jobReference": {"projectId": "p1", "jobId": "sess-job", "location": "US"},
                                    "statistics": {
                                        "sessionInfo": {"sessionId": "bq-session-abc-123"}
                                    },
                                    "schema": {"fields": []},
                                    "rows": []
                                })
                            } else {
                                json!({
                                    "jobComplete": false,
                                    "jobReference": {"projectId": "p1", "jobId": "poll-job-99", "location": "US"}
                                })
                            }
                        } else if method == "GET" && uri.contains("poll-job-99") {
                            let step = poll_counter.fetch_add(1, Ordering::SeqCst);
                            if step == 0 {
                                json!({
                                    "jobComplete": true,
                                    "jobReference": {"projectId": "p1", "jobId": "poll-job-99", "location": "US"},
                                    "schema": {
                                        "fields": [{"name": "n", "type": "INT64", "mode": "NULLABLE"}]
                                    },
                                    "rows": [{"f": [{"v": "10"}]}],
                                    "pageToken": "next-page-2",
                                    "totalRows": "2"
                                })
                            } else {
                                json!({
                                    "jobComplete": true,
                                    "jobReference": {"projectId": "p1", "jobId": "poll-job-99", "location": "US"},
                                    "schema": {
                                        "fields": [{"name": "n", "type": "INT64", "mode": "NULLABLE"}]
                                    },
                                    "rows": [{"f": [{"v": "20"}]}],
                                    "totalRows": "2"
                                })
                            }
                        } else {
                            json!({"jobComplete": true, "schema": {"fields": []}, "rows": []})
                        };

                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(resp_json.to_string())))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    let mut cfg = BigQueryClientConfig::new("p1");
    cfg.dataset_id = Some("d1".to_string());
    cfg.location = Some("US".to_string());
    cfg.rest_endpoint = format!("http://{addr}");
    let client = BigQueryClient::new(cfg).expect("client");

    let paged_res = client
        .query("SELECT n FROM t1", &[], None)
        .await
        .expect("poll + page drain");
    assert_eq!(paged_res.rows.len(), 2);
    assert_eq!(paged_res.rows[0][0], BigQueryCellValue::Int64(10));
    assert_eq!(paged_res.rows[1][0], BigQueryCellValue::Int64(20));

    let dry = client
        .dry_run("SELECT col_a FROM d1.t1", &[])
        .await
        .expect("dry_run");
    assert_eq!(dry.total_bytes_processed, 65536);
    assert_eq!(dry.total_bytes_billed, 10_485_760);
    assert_eq!(dry.referenced_tables, vec!["p1.d1.t1".to_string()]);
    assert_eq!(dry.schema.len(), 1);
    assert_eq!(dry.schema[0].name, "col_a");

    let begin_opts = BigQueryQueryOptions {
        create_session: true,
        ..BigQueryQueryOptions::default()
    };
    let begin_res = client
        .query_with_options("BEGIN TRANSACTION", &[], &begin_opts)
        .await
        .expect("begin session");
    assert_eq!(begin_res.session_id.as_deref(), Some("bq-session-abc-123"));
}

#[derive(Clone, Debug, Default)]
struct RecordingRead {
    sessions: Arc<std::sync::Mutex<Vec<model::CreateReadSessionRequest>>>,
}

impl google_cloud_bigquery::stub::Read for RecordingRead {
    async fn create_read_session(
        &self,
        req: model::CreateReadSessionRequest,
        _options: RequestOptions,
    ) -> google_cloud_bigquery::Result<GaxResponse<model::ReadSession>> {
        self.sessions.lock().unwrap().push(req);
        let session = model::ReadSession::new()
            .set_name("projects/p1/locations/US/sessions/s1")
            .set_arrow_schema(
                model::ArrowSchema::new().set_serialized_schema(Bytes::from_static(b"SCHEMA00")),
            )
            .set_streams(vec![
                model::ReadStream::new().set_name("projects/p1/locations/US/sessions/s1/streams/0"),
                model::ReadStream::new().set_name("projects/p1/locations/US/sessions/s1/streams/1"),
            ]);
        Ok(GaxResponse::from(session))
    }

    async fn read_rows(
        &self,
        req: model::ReadRowsRequest,
        _options: RequestOptions,
    ) -> google_cloud_bigquery::Result<ResponseStream<model::ReadRowsResponse>> {
        let (tx, rx) = mpsc::channel(4);
        if req.read_stream.ends_with("/streams/0") {
            let r0 = model::ReadRowsResponse::new()
                .set_row_count(3)
                .set_arrow_record_batch(
                    model::ArrowRecordBatch::new()
                        .set_serialized_record_batch(Bytes::from_static(b"BATCH-A0")),
                );
            let r1 = model::ReadRowsResponse::new()
                .set_row_count(2)
                .set_arrow_record_batch(
                    model::ArrowRecordBatch::new()
                        .set_serialized_record_batch(Bytes::from_static(b"BATCH-A1")),
                );
            let _ = tx.try_send(Ok(r0));
            let _ = tx.try_send(Ok(r1));
        } else {
            let r0 = model::ReadRowsResponse::new()
                .set_row_count(4)
                .set_arrow_record_batch(
                    model::ArrowRecordBatch::new()
                        .set_serialized_record_batch(Bytes::from_static(b"BATCH-B0")),
                );
            let _ = tx.try_send(Ok(r0));
        }
        drop(tx);
        Ok(ResponseStream::from(rx))
    }
}

#[tokio::test]
async fn read_table_writes_schema_then_stream_batches_in_order() {
    let stub = RecordingRead::default();
    let mut cfg = BigQueryClientConfig::new("p1");
    cfg.dataset_id = Some("d1".into());
    let client =
        BigQueryClient::with_read_client(cfg, Read::from_stub(stub.clone())).expect("client");
    let (shm_name, byte_len, rows, region) = client
        .read_table_to_shm_arrow_with_compression(
            "p1",
            "d1",
            "t1",
            &["id".into(), "name".into()],
            Some("id > 10"),
            2,
            BigQueryArrowCompression::Zstd,
        )
        .await
        .expect("read");
    assert_eq!(rows, 9);
    let req = stub.sessions.lock().unwrap()[0].clone();
    assert_eq!(req.parent, "projects/p1");
    assert_eq!(req.max_stream_count, 2);
    let session = req.read_session.expect("read_session");
    assert_eq!(session.table, "projects/p1/datasets/d1/tables/t1");
    assert_eq!(session.data_format, model::DataFormat::Arrow);
    let opts = session.read_options.expect("read_options");
    assert_eq!(
        opts.selected_fields,
        vec!["id".to_string(), "name".to_string()]
    );
    assert_eq!(opts.row_restriction, "id > 10");
    assert_eq!(
        opts.arrow_serialization_options()
            .map(|o| o.buffer_compression.clone()),
        Some(model::arrow_serialization_options::CompressionCodec::Zstd)
    );
    // SAFETY: `region` is the live mapping returned by the reader and nothing writes to it concurrently.
    let slice = unsafe { region.as_slice() };
    let header = ShmArrowFrameHeader::from_slice(slice).expect("header");
    assert_eq!(header.byte_len as usize, byte_len);
    let payload = &slice[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + byte_len];
    let expected: Vec<u8> = [
        b"SCHEMA00".as_slice(),
        b"BATCH-A0",
        b"BATCH-A1",
        b"BATCH-B0",
        &ARROW_IPC_EOS_MARKER,
    ]
    .concat();
    assert_eq!(payload, expected.as_slice());
    assert!(shm_name.starts_with('/'));
    assert!(!vertebra_db::arrow_shm::release_shm_arrow_frame(&shm_name));
}

#[test]
fn append_plan_assigns_offsets_per_record_batch() {
    let ipc = build_mock_arrow_ipc_stream(b"SCHEMA", &[(b"B1", 3), (b"B2", 2), (b"B3", 4)]);
    let plan = ArrowAppendPlan::build(&ipc, BigQueryWriteMode::Pending).expect("plan");
    assert_eq!(
        plan.requests.iter().map(|r| r.offset).collect::<Vec<_>>(),
        vec![Some(0), Some(3), Some(5)]
    );
    assert_eq!(
        plan.requests
            .iter()
            .map(|r| r.row_count)
            .collect::<Vec<_>>(),
        vec![3, 2, 4]
    );
    assert_eq!(plan.total_rows(), 9);
    assert_eq!(
        &plan.schema[..],
        &build_encapsulated_arrow_frame(1, b"SCHEMA", 0)[..]
    );
    assert_eq!(
        &plan.requests[1].record_batch[..],
        &build_encapsulated_arrow_frame(3, b"B2", 2)[..]
    );
    let default_plan = ArrowAppendPlan::build(&ipc, BigQueryWriteMode::Default).expect("plan");
    assert!(default_plan.requests.iter().all(|r| r.offset.is_none()));
}

#[test]
fn append_plan_verification_rejects_missing_and_mismatched_offsets() {
    let ipc = build_mock_arrow_ipc_stream(b"SCHEMA", &[(b"B1", 3), (b"B2", 2)]);
    let plan = ArrowAppendPlan::build(&ipc, BigQueryWriteMode::Committed).expect("plan");
    assert_eq!(
        plan.verify_responses(&[Some(0), Some(3)])
            .expect("verified"),
        5
    );
    assert!(matches!(
        plan.verify_responses(&[Some(0)]),
        Err(BigQueryError::AppendVerification(_))
    ));
    assert!(matches!(
        plan.verify_responses(&[Some(0), Some(4)]),
        Err(BigQueryError::AppendVerification(_))
    ));
    let default_plan = ArrowAppendPlan::build(&ipc, BigQueryWriteMode::Default).expect("plan");
    assert_eq!(
        default_plan
            .verify_responses(&[None, None])
            .expect("verified"),
        5
    );
}

#[test]
fn append_plan_rejects_malformed_streams() {
    let schema = build_encapsulated_arrow_frame(1, b"SCHEMA", 0);
    let batch = build_encapsulated_arrow_frame(3, b"B1", 3);
    let mut negative_vtable = schema.clone();
    negative_vtable[32..36].copy_from_slice(&1000i32.to_le_bytes());
    let oversized =
        build_encapsulated_arrow_frame(3, &vec![0u8; MAX_APPEND_ROWS_CHUNK_BYTES + 8], 1);
    let cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "missing continuation marker",
            b"ARROW1\0\0garbage-bytes".to_vec(),
        ),
        ("record batch before schema", batch.clone()),
        (
            "dictionary batch",
            [
                schema.clone(),
                build_encapsulated_arrow_frame(2, b"DICT", 0),
            ]
            .concat(),
        ),
        ("negative vtable offset", negative_vtable),
        (
            "oversized record batch",
            [schema.clone(), oversized].concat(),
        ),
        (
            "truncated body",
            [schema.clone(), batch[..batch.len() - 8].to_vec()].concat(),
        ),
        ("duplicate schema", [schema.clone(), schema].concat()),
    ];
    for (label, bytes) in cases {
        let outcome = ArrowAppendPlan::build(&bytes, BigQueryWriteMode::Default);
        assert!(
            matches!(outcome, Err(BigQueryError::InvalidArgument(_))),
            "{label}: {outcome:?}"
        );
    }
    assert_eq!(
        ArrowAppendPlan::build(&[], BigQueryWriteMode::Default)
            .expect("empty")
            .requests
            .len(),
        0
    );
}

async fn serve_json_routes(
    routes: Vec<(&'static str, &'static str, u16, Value)>,
) -> (std::net::SocketAddr, Arc<std::sync::Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let queue = Arc::new(std::sync::Mutex::new(routes));
    let recorded = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let queue_srv = Arc::clone(&queue);
    let recorded_srv = Arc::clone(&recorded);

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let queue = Arc::clone(&queue_srv);
            let recorded = Arc::clone(&recorded_srv);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let queue = Arc::clone(&queue);
                    let recorded = Arc::clone(&recorded);
                    async move {
                        let method = req.method().as_str().to_string();
                        let target = req
                            .uri()
                            .path_and_query()
                            .map(|pq| pq.as_str().to_string())
                            .unwrap_or_else(|| req.uri().path().to_string());
                        let _ = req.into_body().collect().await;
                        recorded.lock().expect("lock").push(target.clone());

                        let matched = {
                            let mut guard = queue.lock().expect("lock");
                            if let Some(idx) = guard.iter().position(|(m, prefix, _, _)| {
                                *m == method && target.starts_with(prefix)
                            }) {
                                let (_, _, status, body) = guard.remove(idx);
                                (status, body)
                            } else {
                                (
                                    404,
                                    json!({"error": {"code": 404, "message": "unmatched route"}}),
                                )
                            }
                        };

                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(
                                    StatusCode::from_u16(matched.0)
                                        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                                )
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(matched.1.to_string())))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    (addr, recorded)
}

#[tokio::test]
async fn query_ignores_errors_warnings_without_error_result() {
    let (addr, _) = serve_json_routes(vec![(
        "POST",
        "/bigquery/v2/projects/p1/queries",
        200,
        json!({
            "jobComplete": true,
            "jobReference": {"jobId": "j1", "location": "US"},
            "schema": {"fields": [{"name": "n", "type": "INT64", "mode": "NULLABLE"}]},
            "rows": [{"f": [{"v": "1"}]}],
            "totalRows": "1",
            "errors": [{"reason": "warning", "message": "slot contention"}]
        }),
    )])
    .await;

    let mut cfg = BigQueryClientConfig::new("p1");
    cfg.rest_endpoint = format!("http://{addr}");
    let client = BigQueryClient::new(cfg).expect("client");

    let res = client
        .query_with_options("SELECT 1", &[], &BigQueryQueryOptions::default())
        .await
        .expect("warning in errors[] should not fail query");
    assert_eq!(res.rows, vec![vec![BigQueryCellValue::Int64(1)]]);
}

#[tokio::test]
async fn query_fails_on_status_error_result() {
    let (addr, _) = serve_json_routes(vec![(
        "POST",
        "/bigquery/v2/projects/p1/jobs",
        200,
        json!({
            "status": {
                "state": "DONE",
                "errorResult": {
                    "reason": "invalidQuery",
                    "message": "Syntax error at [1:1]"
                }
            }
        }),
    )])
    .await;

    let mut cfg = BigQueryClientConfig::new("p1");
    cfg.rest_endpoint = format!("http://{addr}");
    let client = BigQueryClient::new(cfg).expect("client");

    let opts = BigQueryQueryOptions {
        destination_table: Some("d1.t2".into()),
        ..Default::default()
    };
    let err = client
        .query_with_options("SELECT * FROM", &[], &opts)
        .await
        .expect_err("status.errorResult should fail query");

    match err {
        BigQueryError::Api {
            status,
            message,
            reason,
            canonical_status,
        } => {
            assert_eq!(status, 400);
            assert_eq!(message, "Syntax error at [1:1]");
            assert_eq!(reason.as_deref(), Some("invalidQuery"));
            assert!(canonical_status.is_none());
        }
        other => panic!("expected BigQueryError::Api, got {other:?}"),
    }
}

#[tokio::test]
async fn query_maps_http_error_status_and_reason() {
    let (addr, _) = serve_json_routes(vec![(
        "POST",
        "/bigquery/v2/projects/p1/queries",
        403,
        json!({
            "error": {
                "code": 403,
                "message": "Access Denied",
                "status": "PERMISSION_DENIED",
                "errors": [
                    {"reason": "accessDenied", "message": "Access Denied"}
                ]
            }
        }),
    )])
    .await;

    let mut cfg = BigQueryClientConfig::new("p1");
    cfg.rest_endpoint = format!("http://{addr}");
    let client = BigQueryClient::new(cfg).expect("client");

    let err = client
        .query_with_options("SELECT 1", &[], &BigQueryQueryOptions::default())
        .await
        .expect_err("HTTP 403 should fail query");

    match err {
        BigQueryError::Api {
            status,
            message,
            reason,
            canonical_status,
        } => {
            assert_eq!(status, 403);
            assert_eq!(message, "Access Denied");
            assert_eq!(reason.as_deref(), Some("accessDenied"));
            assert_eq!(canonical_status.as_deref(), Some("PERMISSION_DENIED"));
        }
        other => panic!("expected BigQueryError::Api, got {other:?}"),
    }
}

#[tokio::test]
async fn get_query_results_url_encodes_job_location_and_page_token() {
    let (addr, recorded) = serve_json_routes(vec![
        (
            "POST",
            "/bigquery/v2/projects/p1/queries",
            200,
            json!({
                "jobComplete": false,
                "jobReference": {"jobId": "job/1", "location": "asia northeast1"}
            }),
        ),
        (
            "GET",
            "/bigquery/v2/projects/p1/queries/",
            200,
            json!({
                "jobComplete": true,
                "jobReference": {"jobId": "job/1", "location": "asia northeast1"},
                "schema": {"fields": [{"name": "n", "type": "INT64", "mode": "NULLABLE"}]},
                "rows": [{"f": [{"v": "1"}]}],
                "pageToken": "a+b/c=="
            }),
        ),
        (
            "GET",
            "/bigquery/v2/projects/p1/queries/",
            200,
            json!({
                "jobComplete": true,
                "jobReference": {"jobId": "job/1", "location": "asia northeast1"},
                "schema": {"fields": [{"name": "n", "type": "INT64", "mode": "NULLABLE"}]},
                "rows": [{"f": [{"v": "2"}]}]
            }),
        ),
    ])
    .await;

    let mut cfg = BigQueryClientConfig::new("p1");
    cfg.rest_endpoint = format!("http://{addr}");
    let client = BigQueryClient::new(cfg).expect("client");

    let res = client
        .query_with_options("SELECT n FROM t", &[], &BigQueryQueryOptions::default())
        .await
        .expect("paged query succeeds");
    assert_eq!(
        res.rows,
        vec![
            vec![BigQueryCellValue::Int64(1)],
            vec![BigQueryCellValue::Int64(2)],
        ]
    );

    let targets = recorded.lock().expect("lock").clone();
    assert!(
        targets
            .iter()
            .any(|t| t == "/bigquery/v2/projects/p1/queries/job%2F1?formatOptions.useInt64Timestamp=true&location=asia+northeast1"),
        "missing encoded poll target in {targets:?}"
    );
    assert!(
        targets
            .iter()
            .any(|t| t.contains("pageToken=a%2Bb%2Fc%3D%3D")),
        "missing encoded pageToken target in {targets:?}"
    );
}

#[test]
fn invalid_ca_pem_returns_invalid_argument_error() {
    let mut cfg = BigQueryClientConfig::new("p1");
    cfg.ca_pem = Some(b"not-a-valid-pem-certificate".to_vec());
    let err = match BigQueryClient::new(cfg) {
        Ok(_) => panic!("expected invalid ca_pem error"),
        Err(err) => err,
    };
    assert!(
        matches!(err, BigQueryError::InvalidArgument(ref msg) if msg.contains("ca_pem")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn append_plan_build_bytes_slices_frames_zero_copy_and_allows_multi_batch_over_9mib() {
    let five_mib = 5 * 1024 * 1024;
    let batch_a = vec![0xAAu8; five_mib];
    let batch_b = vec![0xBBu8; five_mib];
    let raw_stream =
        build_mock_arrow_ipc_stream(b"SCHEMA-ZERO-COPY", &[(&batch_a, 3), (&batch_b, 4)]);
    assert!(raw_stream.len() > MAX_APPEND_ROWS_CHUNK_BYTES);

    let stream_bytes = Bytes::from(raw_stream);
    let base_ptr = stream_bytes.as_ptr() as usize;
    let end_ptr = base_ptr + stream_bytes.len();

    let plan =
        ArrowAppendPlan::build_bytes(stream_bytes, BigQueryWriteMode::Pending).expect("plan");
    assert_eq!(plan.requests.len(), 2);
    assert_eq!(plan.total_rows(), 7);
    assert_eq!(
        plan.requests.iter().map(|r| r.offset).collect::<Vec<_>>(),
        vec![Some(0), Some(3)]
    );

    let schema_ptr = plan.schema.as_ptr() as usize;
    assert!(
        schema_ptr >= base_ptr && schema_ptr + plan.schema.len() <= end_ptr,
        "schema frame copied instead of slicing backing Bytes"
    );
    for (idx, req) in plan.requests.iter().enumerate() {
        let req_ptr = req.record_batch.as_ptr() as usize;
        assert!(
            req_ptr >= base_ptr && req_ptr + req.record_batch.len() <= end_ptr,
            "record_batch[{idx}] copied instead of slicing backing Bytes"
        );
    }
}

#[tokio::test]
async fn bigquery_client_precomputes_routing_headers_and_endpoints() {
    let captured_headers: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured_headers);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let io = TokioIo::new(stream);
            let svc = service_fn(move |req: Request<Incoming>| {
                let cap = Arc::clone(&cap_clone);
                async move {
                    let hdrs = req
                        .headers()
                        .iter()
                        .map(|(k, v)| {
                            (
                                k.as_str().to_string(),
                                v.to_str().unwrap_or_default().to_string(),
                            )
                        })
                        .collect::<Vec<_>>();
                    *cap.lock().await = hdrs;
                    let _ = req.into_body().collect().await;
                    let resp_json = json!({
                        "jobComplete": true,
                        "schema": {"fields": [{"name": "n", "type": "INT64", "mode": "NULLABLE"}]},
                        "rows": [{"f": [{"v": "1"}]}],
                        "totalRows": "1"
                    });
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(resp_json.to_string())))
                            .unwrap(),
                    )
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await;
        }
    });

    let mut cfg = BigQueryClientConfig::new("google.com:analytics-prod");
    cfg.rest_endpoint = format!("http://{addr}/");
    cfg.auth_options
        .insert("quota_project_id".to_string(), "billing-proj".to_string());
    let client = BigQueryClient::new(cfg).expect("client");

    let expected_endpoint = format!("http://{addr}");
    assert_eq!(client.rest_endpoint(), expected_endpoint);
    assert_eq!(client.storage_endpoint(), DEFAULT_BIGQUERY_STORAGE_ENDPOINT);
    assert_eq!(
        client.routing_header().and_then(|h| h.to_str().ok()),
        Some("project_id=google.com%3Aanalytics-prod")
    );

    let res = client.query("SELECT 1", &[], None).await.expect("query");
    assert_eq!(res.rows, vec![vec![BigQueryCellValue::Int64(1)]]);

    let hdrs = captured_headers.lock().await;
    assert!(
        hdrs.iter().any(|(k, v)| {
            k == "x-goog-request-params" && v == "project_id=google.com%3Aanalytics-prod"
        }),
        "missing x-goog-request-params header in {hdrs:?}"
    );
    assert!(
        hdrs.iter()
            .any(|(k, v)| k == "x-goog-user-project" && v == "billing-proj"),
        "missing x-goog-user-project header in {hdrs:?}"
    );
}

async fn spawn_tls_bigquery_rest_server(
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> (
    std::net::SocketAddr,
    Vec<u8>,
    tokio::sync::oneshot::Receiver<Result<Option<rustls::ProtocolVersion>, String>>,
    tokio::task::JoinHandle<()>,
) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let certified =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string(), "localhost".to_string()])
            .expect("self-signed cert");
    let ca_pem = certified.cert.pem().into_bytes();
    let cert_der = certified.cert.der().clone();
    let key_der =
        rustls::pki_types::PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .expect("tls versions")
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .expect("server config");
    tls_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_cfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (tx, rx) = tokio::sync::oneshot::channel();

    let task = tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        match acceptor.accept(stream).await {
            Ok(tls_stream) => {
                let version = tls_stream.get_ref().1.protocol_version();
                let _ = tx.send(Ok(version));
                let io = TokioIo::new(tls_stream);
                let svc = service_fn(move |req: Request<Incoming>| async move {
                    let _ = req.into_body().collect().await;
                    let resp_json = json!({
                        "jobComplete": true,
                        "schema": {"fields": [{"name": "n", "type": "INT64", "mode": "NULLABLE"}]},
                        "rows": [{"f": [{"v": "7"}]}],
                        "totalRows": "1"
                    });
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(resp_json.to_string())))
                            .unwrap(),
                    )
                });
                let _ = hyper_util::server::conn::auto::Builder::new(
                    hyper_util::rt::TokioExecutor::new(),
                )
                .serve_connection(io, svc)
                .await;
            }
            Err(err) => {
                let _ = tx.send(Err(err.to_string()));
            }
        }
    });

    (addr, ca_pem, rx, task)
}

#[tokio::test]
async fn test_tls_profile_strict_succeeds_on_tls13_and_rejects_tls12_and_http() {
    let (addr, ca_pem, rx, task) = spawn_tls_bigquery_rest_server(&[&rustls::version::TLS13]).await;
    let mut cfg = BigQueryClientConfig::new("p1");
    assert_eq!(cfg.tls_profile, TlsProfile::Compatible);
    cfg.rest_endpoint = format!("https://127.0.0.1:{}", addr.port());
    cfg.ca_pem = Some(ca_pem);
    cfg.tls_profile = TlsProfile::Strict;
    cfg.auth_options.insert(
        "access_token".to_string(),
        "test-token-placeholder".to_string(),
    );
    let client = BigQueryClient::new(cfg).expect("strict TLS 1.3 client");
    let res = client
        .query("SELECT 7", &[], None)
        .await
        .expect("TLS 1.3 query succeeds");
    assert_eq!(res.rows, vec![vec![BigQueryCellValue::Int64(7)]]);
    assert_eq!(
        rx.await
            .expect("server handshake result")
            .expect("TLS 1.3 handshake"),
        Some(rustls::ProtocolVersion::TLSv1_3)
    );
    drop(client);
    task.await.expect("server task");

    let (addr12, ca_pem12, rx12, task12) =
        spawn_tls_bigquery_rest_server(&[&rustls::version::TLS12]).await;
    let mut strict_12_cfg = BigQueryClientConfig::new("p1");
    strict_12_cfg.rest_endpoint = format!("https://127.0.0.1:{}", addr12.port());
    strict_12_cfg.ca_pem = Some(ca_pem12.clone());
    strict_12_cfg.tls_profile = TlsProfile::Strict;
    strict_12_cfg.auth_options.insert(
        "access_token".to_string(),
        "test-token-placeholder".to_string(),
    );
    let strict_12_client = BigQueryClient::new(strict_12_cfg).expect("strict client builds");
    let err = strict_12_client
        .query("SELECT 7", &[], None)
        .await
        .expect_err("strict profile must reject TLS 1.2-only server");
    assert!(
        matches!(err, BigQueryError::Http(_)),
        "expected BigQueryError::Http on TLS 1.2 rejection, got {err:?}"
    );
    assert!(
        rx12.await.expect("server handshake result").is_err(),
        "server should observe failed TLS 1.2 handshake under strict profile"
    );
    drop(strict_12_client);
    task12.await.expect("server task");

    let (addr12_compat, ca_pem12_compat, rx12_compat, task12_compat) =
        spawn_tls_bigquery_rest_server(&[&rustls::version::TLS12]).await;
    let mut compat_12_cfg = BigQueryClientConfig::new("p1");
    compat_12_cfg.rest_endpoint = format!("https://127.0.0.1:{}", addr12_compat.port());
    compat_12_cfg.ca_pem = Some(ca_pem12_compat);
    compat_12_cfg.tls_profile = TlsProfile::Compatible;
    compat_12_cfg.auth_options.insert(
        "access_token".to_string(),
        "test-token-placeholder".to_string(),
    );
    let compat_12_client = BigQueryClient::new(compat_12_cfg).expect("compatible client builds");
    let compat_res = compat_12_client
        .query("SELECT 7", &[], None)
        .await
        .expect("compatible profile accepts TLS 1.2");
    assert_eq!(compat_res.rows, vec![vec![BigQueryCellValue::Int64(7)]]);
    assert_eq!(
        rx12_compat
            .await
            .expect("server handshake result")
            .expect("TLS 1.2 handshake"),
        Some(rustls::ProtocolVersion::TLSv1_2)
    );
    drop(compat_12_client);
    task12_compat.await.expect("server task");

    for bad_rest in [
        "http://127.0.0.1:8080",
        "HTTP://127.0.0.1:8080",
        "  HTTP://127.0.0.1:8080 ",
        "127.0.0.1:8080",
    ] {
        let mut http_rest_cfg = BigQueryClientConfig::new("p1");
        http_rest_cfg.rest_endpoint = bad_rest.to_string();
        http_rest_cfg.tls_profile = TlsProfile::Strict;
        assert_eq!(
            http_rest_cfg.effective_rest_endpoint(),
            "http://127.0.0.1:8080"
        );
        let err = match BigQueryClient::new(http_rest_cfg) {
            Ok(_) => panic!("strict profile must reject cleartext rest_endpoint {bad_rest:?}"),
            Err(err) => err,
        };
        assert!(
            matches!(err, BigQueryError::InvalidArgument(ref msg) if msg.contains("strict")),
            "unexpected error for rest_endpoint {bad_rest:?}: {err:?}"
        );
    }

    for bad_storage in [
        "http://127.0.0.1:9090",
        "HTTP://127.0.0.1:9090",
        "  http://127.0.0.1:9090 ",
        "127.0.0.1:9090",
    ] {
        let mut http_storage_cfg = BigQueryClientConfig::new("p1");
        http_storage_cfg.rest_endpoint = "https://bigquery.googleapis.com".to_string();
        http_storage_cfg.storage_endpoint = bad_storage.to_string();
        http_storage_cfg.tls_profile = TlsProfile::Strict;
        assert_eq!(
            http_storage_cfg.effective_storage_endpoint(),
            "http://127.0.0.1:9090"
        );
        let err = match BigQueryClient::new(http_storage_cfg) {
            Ok(_) => {
                panic!("strict profile must reject cleartext storage_endpoint {bad_storage:?}")
            }
            Err(err) => err,
        };
        assert!(
            matches!(err, BigQueryError::InvalidArgument(ref msg) if msg.contains("strict")),
            "unexpected error for storage_endpoint {bad_storage:?}: {err:?}"
        );
    }

    let mut upper_https_cfg = BigQueryClientConfig::new("p1");
    upper_https_cfg.rest_endpoint = "  HTTPS://bigquery.googleapis.com/ ".to_string();
    upper_https_cfg.storage_endpoint = "HTTPS://bigquerystorage.googleapis.com:443".to_string();
    upper_https_cfg.tls_profile = TlsProfile::Strict;
    assert_eq!(
        upper_https_cfg.effective_rest_endpoint(),
        "https://bigquery.googleapis.com"
    );
    assert_eq!(
        upper_https_cfg.effective_storage_endpoint(),
        "https://bigquerystorage.googleapis.com:443"
    );
    let upper_client = BigQueryClient::new(upper_https_cfg).expect("uppercase HTTPS client");
    assert_eq!(
        upper_client.rest_endpoint(),
        "https://bigquery.googleapis.com"
    );
    assert_eq!(
        upper_client.storage_endpoint(),
        "https://bigquerystorage.googleapis.com:443"
    );

    let mut invalid_pem_strict_cfg = BigQueryClientConfig::new("p1");
    invalid_pem_strict_cfg.tls_profile = TlsProfile::Strict;
    invalid_pem_strict_cfg.ca_pem = Some(b"not-a-valid-pem-certificate".to_vec());
    let err = match BigQueryClient::new(invalid_pem_strict_cfg) {
        Ok(_) => panic!("strict profile must reject invalid ca_pem"),
        Err(err) => err,
    };
    assert!(
        matches!(err, BigQueryError::InvalidArgument(ref msg) if msg.contains("ca_pem")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_parse_tls_profile_valid_and_invalid() {
    assert_eq!(
        parse_tls_profile("compatible").unwrap(),
        TlsProfile::Compatible
    );
    assert_eq!(parse_tls_profile("Strict").unwrap(), TlsProfile::Strict);
    assert_eq!(
        parse_tls_profile("  STRICT \n").unwrap(),
        TlsProfile::Strict
    );

    for raw in ["", "   ", "modern", "tls1.3", "strict-ish"] {
        let err = parse_tls_profile(raw).expect_err("invalid tls_profile must fail");
        assert!(
            matches!(err, BigQueryError::InvalidArgument(ref msg) if msg.contains("compatible") && msg.contains("strict")),
            "unexpected error for {raw:?}: {err:?}"
        );
    }
}

fn encode_storage_read_frames(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    compression: Option<CompressionType>,
) -> (Bytes, Vec<(Bytes, i64)>) {
    let opts = IpcWriteOptions::default()
        .try_with_compression(compression)
        .expect("ipc write options");
    let mut buf = Vec::new();
    let mut writer =
        StreamWriter::try_new_with_options(&mut buf, schema.as_ref(), opts).expect("writer");
    let schema_end = writer.get_ref().len();
    let mut ranges = Vec::with_capacity(batches.len());
    let mut prev = schema_end;
    for batch in batches {
        writer.write(batch).expect("write batch");
        let end = writer.get_ref().len();
        ranges.push((prev, end, batch.num_rows() as i64));
        prev = end;
    }
    writer.finish().expect("finish");
    let all = Bytes::from(buf);
    let schema_bytes = all.slice(0..schema_end);
    let batch_frames = ranges
        .into_iter()
        .map(|(start, end, rows)| (all.slice(start..end), rows))
        .collect();
    (schema_bytes, batch_frames)
}

fn test_stream_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]))
}

fn test_stream_batch(schema: &SchemaRef, ids: &[i64], labels: &[Option<&str>]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(labels.to_vec())),
        ],
    )
    .expect("record batch")
}

#[derive(Clone, Debug)]
struct StreamingReadStub {
    schema_bytes: Bytes,
    stream_batches: HashMap<String, Vec<(Bytes, i64)>>,
    sessions: Arc<std::sync::Mutex<Vec<model::CreateReadSessionRequest>>>,
    sent_batches: Arc<AtomicUsize>,
    active_streams: Arc<AtomicUsize>,
    sent_notify: Arc<tokio::sync::Notify>,
    drained_notify: Arc<tokio::sync::Notify>,
}

struct ActiveStreamGuard {
    active: Arc<AtomicUsize>,
    drained_notify: Arc<tokio::sync::Notify>,
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        if self.active.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.drained_notify.notify_waiters();
        }
    }
}

impl google_cloud_bigquery::stub::Read for StreamingReadStub {
    async fn create_read_session(
        &self,
        req: model::CreateReadSessionRequest,
        _options: RequestOptions,
    ) -> google_cloud_bigquery::Result<GaxResponse<model::ReadSession>> {
        self.sessions.lock().unwrap().push(req);
        let mut names: Vec<String> = self.stream_batches.keys().cloned().collect();
        names.sort();
        let streams = names
            .into_iter()
            .map(|name| model::ReadStream::new().set_name(name))
            .collect::<Vec<_>>();
        let session = model::ReadSession::new()
            .set_name("projects/p1/locations/US/sessions/s-stream")
            .set_arrow_schema(
                model::ArrowSchema::new().set_serialized_schema(self.schema_bytes.clone()),
            )
            .set_streams(streams);
        Ok(GaxResponse::from(session))
    }

    async fn read_rows(
        &self,
        req: model::ReadRowsRequest,
        _options: RequestOptions,
    ) -> google_cloud_bigquery::Result<ResponseStream<model::ReadRowsResponse>> {
        let batches = self
            .stream_batches
            .get(&req.read_stream)
            .cloned()
            .unwrap_or_default();
        let sent_counter = Arc::clone(&self.sent_batches);
        let active = Arc::clone(&self.active_streams);
        let sent_notify = Arc::clone(&self.sent_notify);
        let drained_notify = Arc::clone(&self.drained_notify);
        active.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(async move {
            let _guard = ActiveStreamGuard {
                active,
                drained_notify,
            };
            for (payload, rows) in batches {
                let resp = model::ReadRowsResponse::new()
                    .set_row_count(rows)
                    .set_arrow_record_batch(
                        model::ArrowRecordBatch::new().set_serialized_record_batch(payload),
                    );
                if tx.send(Ok(resp)).await.is_err() {
                    return;
                }
                sent_counter.fetch_add(1, Ordering::SeqCst);
                sent_notify.notify_waiters();
            }
        });
        Ok(ResponseStream::from(rx))
    }
}

#[tokio::test]
async fn read_table_stream_enforces_backpressure_snapshot_time_compression_and_cancel() {
    let schema = test_stream_schema();
    let s0_batches: Vec<RecordBatch> = (0..5)
        .map(|i| test_stream_batch(&schema, &[i * 2, i * 2 + 1], &[Some("lz4"), None]))
        .collect();
    let s1_batches: Vec<RecordBatch> = (0..5)
        .map(|i| test_stream_batch(&schema, &[100 + i], &[Some("zstd")]))
        .collect();

    let (schema_bytes, s0_frames) =
        encode_storage_read_frames(&schema, &s0_batches, Some(CompressionType::LZ4_FRAME));
    let (_, s1_frames) =
        encode_storage_read_frames(&schema, &s1_batches, Some(CompressionType::ZSTD));

    let mut stream_batches = HashMap::new();
    stream_batches.insert(
        "projects/p1/locations/US/sessions/s-stream/streams/0".to_string(),
        s0_frames,
    );
    stream_batches.insert(
        "projects/p1/locations/US/sessions/s-stream/streams/1".to_string(),
        s1_frames,
    );

    let stub = StreamingReadStub {
        schema_bytes: schema_bytes.clone(),
        stream_batches: stream_batches.clone(),
        sessions: Arc::new(std::sync::Mutex::new(Vec::new())),
        sent_batches: Arc::new(AtomicUsize::new(0)),
        active_streams: Arc::new(AtomicUsize::new(0)),
        sent_notify: Arc::new(tokio::sync::Notify::new()),
        drained_notify: Arc::new(tokio::sync::Notify::new()),
    };
    let cfg = BigQueryClientConfig::new("p1");
    let client =
        BigQueryClient::with_read_client(cfg, Read::from_stub(stub.clone())).expect("client");

    let snapshot_micros = 1_700_000_000_123_456_i64;
    let opts = BigQueryReadStreamOptions {
        selected_fields: vec!["id".to_string(), "label".to_string()],
        row_restriction: Some("id >= 0".to_string()),
        max_streams: 2,
        compression: BigQueryArrowCompression::Lz4Frame,
        snapshot_time_unix_micros: Some(snapshot_micros),
        channel_capacity: 1,
        resume_policy: BigQueryReadResumePolicy::default(),
    };
    let mut stream = client
        .read_table_stream("p1", "d1", "t1", opts)
        .await
        .expect("read_table_stream");
    assert_eq!(stream.schema(), schema);

    // Verify snapshot_time propagated into TableModifiers.
    let req = stub.sessions.lock().unwrap()[0].clone();
    let ts = req
        .read_session
        .expect("session")
        .table_modifiers
        .expect("table_modifiers")
        .snapshot_time
        .expect("snapshot_time");
    assert_eq!(ts.seconds(), 1_700_000_000);
    assert_eq!(ts.nanos(), 123_456_000);

    // Before polling, wait deterministically for initial batches to fill bounded buffers and verify
    // backpressure halts producers strictly below all 10 batches.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let notified = stub.sent_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if stub.sent_batches.load(Ordering::SeqCst) >= 2 {
                break;
            }
            notified.await;
        }
    })
    .await
    .expect("producers should send initial batches before backpressure halts them");
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let sent_before_poll = stub.sent_batches.load(Ordering::SeqCst);
    assert!(
        (2..10).contains(&sent_before_poll),
        "expected backpressure to buffer between 2 and 9 batches before polling, got {sent_before_poll}"
    );

    let mut total_rows = 0usize;
    let mut total_batches = 0usize;
    while let Some(item) = stream.next_batch().await {
        let batch = item.expect("batch ok");
        total_rows += batch.num_rows();
        total_batches += 1;
    }
    assert_eq!(total_batches, 10);
    assert_eq!(total_rows, 15);

    // Empty read session (0 streams) must yield valid schema and immediate EOF.
    let empty_stub = StreamingReadStub {
        schema_bytes: schema_bytes.clone(),
        stream_batches: HashMap::new(),
        sessions: Arc::new(std::sync::Mutex::new(Vec::new())),
        sent_batches: Arc::new(AtomicUsize::new(0)),
        active_streams: Arc::new(AtomicUsize::new(0)),
        sent_notify: Arc::new(tokio::sync::Notify::new()),
        drained_notify: Arc::new(tokio::sync::Notify::new()),
    };
    let empty_client = BigQueryClient::with_read_client(
        BigQueryClientConfig::new("p1"),
        Read::from_stub(empty_stub),
    )
    .expect("empty client");
    let mut empty_stream = empty_client
        .read_table_stream("p1", "d1", "t1", BigQueryReadStreamOptions::default())
        .await
        .expect("empty stream");
    assert_eq!(empty_stream.schema(), schema);
    assert!(empty_stream.next_batch().await.is_none());

    // Out-of-range snapshot_time_unix_micros must fail before session RPC.
    let bad_ts_opts = BigQueryReadStreamOptions {
        snapshot_time_unix_micros: Some(i64::MAX),
        ..Default::default()
    };
    let bad_ts_err = match client
        .read_table_stream("p1", "d1", "t1", bad_ts_opts)
        .await
    {
        Ok(_) => panic!("out-of-range snapshot_time must fail"),
        Err(err) => err,
    };
    assert!(matches!(bad_ts_err, BigQueryError::InvalidArgument(_)));

    // Mid-stream cancel_handle().cancel() and drop must abort worker tasks promptly.
    let cancel_stub = StreamingReadStub {
        schema_bytes,
        stream_batches,
        sessions: Arc::new(std::sync::Mutex::new(Vec::new())),
        sent_batches: Arc::new(AtomicUsize::new(0)),
        active_streams: Arc::new(AtomicUsize::new(0)),
        sent_notify: Arc::new(tokio::sync::Notify::new()),
        drained_notify: Arc::new(tokio::sync::Notify::new()),
    };
    let cancel_client = BigQueryClient::with_read_client(
        BigQueryClientConfig::new("p1"),
        Read::from_stub(cancel_stub.clone()),
    )
    .expect("cancel client");
    let mut cancel_stream = cancel_client
        .read_table_stream(
            "p1",
            "d1",
            "t1",
            BigQueryReadStreamOptions {
                channel_capacity: 1,
                ..Default::default()
            },
        )
        .await
        .expect("cancel stream");
    let _first = cancel_stream
        .next_batch()
        .await
        .expect("first")
        .expect("ok");
    cancel_stream
        .cancel_handle()
        .expect("cancel handle")
        .cancel()
        .await
        .expect("cancel ok");
    let cancel_err = cancel_stream
        .next_batch()
        .await
        .expect("cancelled item")
        .expect_err("must yield Cancelled");
    assert!(matches!(cancel_err, TransportError::Cancelled));
    assert_eq!(cancel_err.sqlstate(), Some("57014"));
    drop(cancel_stream);

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let notified = cancel_stub.drained_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if cancel_stub.active_streams.load(Ordering::SeqCst) == 0 {
                break;
            }
            notified.await;
        }
    })
    .await
    .expect("all spawned ReadRows streams must close after cancel/drop");
    assert_eq!(
        cancel_stub.active_streams.load(Ordering::SeqCst),
        0,
        "all spawned ReadRows streams must close after cancel/drop"
    );
}

#[derive(Clone, Debug)]
struct FatalSiblingReadStub {
    schema_bytes: Bytes,
    sibling_started: Arc<tokio::sync::Notify>,
    active_siblings: Arc<AtomicUsize>,
    drained_notify: Arc<tokio::sync::Notify>,
}

impl google_cloud_bigquery::stub::Read for FatalSiblingReadStub {
    async fn create_read_session(
        &self,
        _req: model::CreateReadSessionRequest,
        _options: RequestOptions,
    ) -> google_cloud_bigquery::Result<GaxResponse<model::ReadSession>> {
        let session = model::ReadSession::new()
            .set_name("projects/p1/locations/US/sessions/s-fatal")
            .set_arrow_schema(
                model::ArrowSchema::new().set_serialized_schema(self.schema_bytes.clone()),
            )
            .set_streams(vec![
                model::ReadStream::new()
                    .set_name("projects/p1/locations/US/sessions/s-fatal/streams/sibling"),
                model::ReadStream::new()
                    .set_name("projects/p1/locations/US/sessions/s-fatal/streams/failing"),
            ]);
        Ok(GaxResponse::from(session))
    }

    async fn read_rows(
        &self,
        req: model::ReadRowsRequest,
        _options: RequestOptions,
    ) -> google_cloud_bigquery::Result<ResponseStream<model::ReadRowsResponse>> {
        let (tx, rx) = mpsc::channel(1);
        if req.read_stream.ends_with("/streams/sibling") {
            let active = Arc::clone(&self.active_siblings);
            let drained_notify = Arc::clone(&self.drained_notify);
            let started = Arc::clone(&self.sibling_started);
            active.fetch_add(1, Ordering::SeqCst);
            started.notify_waiters();
            tokio::spawn(async move {
                let _guard = ActiveStreamGuard {
                    active,
                    drained_notify,
                };
                tx.closed().await;
            });
        } else {
            let started = Arc::clone(&self.sibling_started);
            let active = Arc::clone(&self.active_siblings);
            tokio::spawn(async move {
                let notified = started.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if active.load(Ordering::SeqCst) == 0 {
                    notified.await;
                }
                let err = GaxError::service(
                    RpcStatus::default()
                        .set_code(RpcCode::PermissionDenied)
                        .set_message("fatal stream error"),
                );
                let _ = tx.send(Err(err)).await;
            });
        }
        Ok(ResponseStream::from(rx))
    }
}

#[tokio::test]
async fn read_table_stream_fatal_error_terminates_sibling_streams_promptly() {
    let schema = test_stream_schema();
    let (schema_bytes, _) = encode_storage_read_frames(&schema, &[], None);
    let stub = FatalSiblingReadStub {
        schema_bytes,
        sibling_started: Arc::new(tokio::sync::Notify::new()),
        active_siblings: Arc::new(AtomicUsize::new(0)),
        drained_notify: Arc::new(tokio::sync::Notify::new()),
    };
    let client = BigQueryClient::with_read_client(
        BigQueryClientConfig::new("p1"),
        Read::from_stub(stub.clone()),
    )
    .expect("client");

    let mut stream = client
        .read_table_stream("p1", "d1", "t1", BigQueryReadStreamOptions::default())
        .await
        .expect("stream");

    let err = stream
        .next_batch()
        .await
        .expect("fatal error item")
        .expect_err("fatal error must propagate");
    assert!(
        matches!(err, TransportError::Io(_)),
        "expected fatal TransportError::Io (not Cancelled), got {err:?}"
    );

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let notified = stub.drained_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if stub.active_siblings.load(Ordering::SeqCst) == 0 {
                break;
            }
            notified.await;
        }
    })
    .await
    .expect("sibling ReadRows stream must terminate promptly on fatal error");
    assert_eq!(stub.active_siblings.load(Ordering::SeqCst), 0);
}

#[derive(Clone, Debug)]
struct ResumingReadStub {
    schema_bytes: Bytes,
    first_batch: (Bytes, i64),
    second_batch: (Bytes, i64),
    fail_code: RpcCode,
    fail_count: usize,
    requests: Arc<std::sync::Mutex<Vec<model::ReadRowsRequest>>>,
}

impl google_cloud_bigquery::stub::Read for ResumingReadStub {
    async fn create_read_session(
        &self,
        _req: model::CreateReadSessionRequest,
        _options: RequestOptions,
    ) -> google_cloud_bigquery::Result<GaxResponse<model::ReadSession>> {
        let session = model::ReadSession::new()
            .set_name("projects/p1/locations/US/sessions/s-resume")
            .set_arrow_schema(
                model::ArrowSchema::new().set_serialized_schema(self.schema_bytes.clone()),
            )
            .set_streams(vec![
                model::ReadStream::new()
                    .set_name("projects/p1/locations/US/sessions/s-resume/streams/0"),
            ]);
        Ok(GaxResponse::from(session))
    }

    async fn read_rows(
        &self,
        req: model::ReadRowsRequest,
        _options: RequestOptions,
    ) -> google_cloud_bigquery::Result<ResponseStream<model::ReadRowsResponse>> {
        let call_idx = {
            let mut guard = self.requests.lock().unwrap();
            let idx = guard.len();
            guard.push(req);
            idx
        };
        let (tx, rx) = mpsc::channel(4);
        if call_idx == 0 && self.fail_code == RpcCode::Unavailable {
            let r0 = model::ReadRowsResponse::new()
                .set_row_count(self.first_batch.1)
                .set_arrow_record_batch(
                    model::ArrowRecordBatch::new()
                        .set_serialized_record_batch(self.first_batch.0.clone()),
                );
            let _ = tx.try_send(Ok(r0));
            let err = GaxError::service(
                RpcStatus::default()
                    .set_code(self.fail_code)
                    .set_message("transient stream drop"),
            );
            let _ = tx.try_send(Err(err));
        } else if call_idx < self.fail_count {
            let err = GaxError::service(
                RpcStatus::default()
                    .set_code(self.fail_code)
                    .set_message("injected gRPC error"),
            );
            let _ = tx.try_send(Err(err));
        } else {
            let r1 = model::ReadRowsResponse::new()
                .set_row_count(self.second_batch.1)
                .set_arrow_record_batch(
                    model::ArrowRecordBatch::new()
                        .set_serialized_record_batch(self.second_batch.0.clone()),
                );
            let _ = tx.try_send(Ok(r1));
        }
        drop(tx);
        Ok(ResponseStream::from(rx))
    }
}

#[tokio::test]
async fn read_table_stream_resumes_at_exact_offset_and_fails_fast_on_non_retryable() {
    let schema = test_stream_schema();
    let b1 = test_stream_batch(&schema, &[1, 2], &[Some("one"), Some("two")]);
    let b2 = test_stream_batch(
        &schema,
        &[3, 4, 5],
        &[Some("three"), Some("four"), Some("five")],
    );
    let (schema_bytes, frames) = encode_storage_read_frames(
        &schema,
        &[b1.clone(), b2.clone()],
        Some(CompressionType::ZSTD),
    );

    // Retryable UNAVAILABLE after 2 rows must reconnect with offset = 2 and deliver all 5 rows without duplicates.
    let resume_stub = ResumingReadStub {
        schema_bytes: schema_bytes.clone(),
        first_batch: frames[0].clone(),
        second_batch: frames[1].clone(),
        fail_code: RpcCode::Unavailable,
        fail_count: 1,
        requests: Arc::new(std::sync::Mutex::new(Vec::new())),
    };
    let client = BigQueryClient::with_read_client(
        BigQueryClientConfig::new("p1"),
        Read::from_stub(resume_stub.clone()),
    )
    .expect("client");

    let mut stream = client
        .read_table_stream(
            "p1",
            "d1",
            "t1",
            BigQueryReadStreamOptions {
                resume_policy: BigQueryReadResumePolicy {
                    max_retries_per_stream: 2,
                    initial_backoff: std::time::Duration::from_millis(1),
                    max_backoff: std::time::Duration::from_millis(5),
                },
                ..Default::default()
            },
        )
        .await
        .expect("stream");

    let mut all_ids = Vec::new();
    while let Some(item) = stream.next_batch().await {
        let batch = item.expect("batch ok");
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id col");
        for idx in 0..ids.len() {
            all_ids.push(ids.value(idx));
        }
    }
    assert_eq!(all_ids, vec![1, 2, 3, 4, 5]);
    let reqs = resume_stub.requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].offset, 0);
    assert_eq!(reqs[1].offset, 2);

    // Non-retryable PERMISSION_DENIED must fail immediately with 1 call (zero retries).
    let perm_stub = ResumingReadStub {
        schema_bytes: schema_bytes.clone(),
        first_batch: frames[0].clone(),
        second_batch: frames[1].clone(),
        fail_code: RpcCode::PermissionDenied,
        fail_count: 5,
        requests: Arc::new(std::sync::Mutex::new(Vec::new())),
    };
    let perm_client = BigQueryClient::with_read_client(
        BigQueryClientConfig::new("p1"),
        Read::from_stub(perm_stub.clone()),
    )
    .expect("perm client");
    let mut perm_stream = perm_client
        .read_table_stream(
            "p1",
            "d1",
            "t1",
            BigQueryReadStreamOptions {
                resume_policy: BigQueryReadResumePolicy {
                    max_retries_per_stream: 3,
                    initial_backoff: std::time::Duration::from_millis(1),
                    max_backoff: std::time::Duration::from_millis(5),
                },
                ..Default::default()
            },
        )
        .await
        .expect("perm stream");
    let err = perm_stream
        .next_batch()
        .await
        .expect("error item")
        .expect_err("permission denied must surface");
    assert!(matches!(err, TransportError::Io(_)));
    assert_eq!(
        perm_stub.requests.lock().unwrap().len(),
        1,
        "non-retryable PERMISSION_DENIED must not retry"
    );

    // Retry exhaustion: UNAVAILABLE failing 5 times with max_retries_per_stream = 2 makes 3 calls
    // (1 initial + 2 retries) and surfaces TransportError::Io.
    let exhaust_stub = ResumingReadStub {
        schema_bytes,
        first_batch: frames[0].clone(),
        second_batch: frames[1].clone(),
        fail_code: RpcCode::Unavailable,
        fail_count: 5,
        requests: Arc::new(std::sync::Mutex::new(Vec::new())),
    };
    let exhaust_client = BigQueryClient::with_read_client(
        BigQueryClientConfig::new("p1"),
        Read::from_stub(exhaust_stub.clone()),
    )
    .expect("exhaust client");
    let mut exhaust_stream = exhaust_client
        .read_table_stream(
            "p1",
            "d1",
            "t1",
            BigQueryReadStreamOptions {
                resume_policy: BigQueryReadResumePolicy {
                    max_retries_per_stream: 2,
                    initial_backoff: std::time::Duration::from_millis(1),
                    max_backoff: std::time::Duration::from_millis(5),
                },
                ..Default::default()
            },
        )
        .await
        .expect("exhaust stream");
    let first_ok = exhaust_stream
        .next_batch()
        .await
        .expect("first batch before disconnect")
        .expect("first batch ok");
    assert_eq!(first_ok.num_rows(), 2);
    let exhaust_err = exhaust_stream
        .next_batch()
        .await
        .expect("exhaustion error item")
        .expect_err("exhausted retries must surface error");
    assert!(matches!(exhaust_err, TransportError::Io(_)));
    let exhaust_reqs = exhaust_stub.requests.lock().unwrap().clone();
    assert_eq!(
        exhaust_reqs.len(),
        3,
        "expected 1 initial attempt + 2 retries = 3 requests, got {}",
        exhaust_reqs.len()
    );
    assert_eq!(exhaust_reqs[0].offset, 0);
    assert_eq!(exhaust_reqs[1].offset, 2);
    assert_eq!(exhaust_reqs[2].offset, 2);
}

#[tokio::test]
async fn grpc_storage_read_honors_ca_pem_and_strict_tls_fails_closed() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let certified =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string(), "localhost".to_string()])
            .expect("self-signed cert");
    let ca_pem = certified.cert.pem().into_bytes();
    let cert_der = certified.cert.der().clone();
    let key_der =
        rustls::pki_types::PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("tls versions")
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .expect("server config");
    tls_cfg.alpn_protocols = vec![b"h2".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_cfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (trusted_tx, trusted_rx) = tokio::sync::oneshot::channel();
    let (untrusted_tx, untrusted_rx) = tokio::sync::oneshot::channel();

    let server_task = tokio::spawn(async move {
        // First connection: client WITH custom ca_pem must complete TLS handshake cleanly.
        let mut h2_task = None;
        if let Ok((stream, _)) = listener.accept().await {
            let res = acceptor.accept(stream).await;
            let _ = trusted_tx.send(res.is_ok());
            if let Ok(tls_stream) = res {
                let io = TokioIo::new(tls_stream);
                let svc = service_fn(|_req: Request<Incoming>| async move {
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/grpc")
                            .header("grpc-status", "12")
                            .header("grpc-message", "loopback-tls-verified")
                            .body(Full::new(Bytes::new()))
                            .unwrap(),
                    )
                });
                h2_task = Some(tokio::spawn(async move {
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(io, svc)
                    .await;
                }));
            }
        }
        // Second connection: client WITHOUT custom ca_pem must fail TLS certificate verification.
        if let Ok((stream, _)) = listener.accept().await {
            let res = acceptor.accept(stream).await;
            let _ = untrusted_tx.send(res.is_err());
        }
        if let Some(handle) = h2_task {
            handle.abort();
        }
    });

    // 1. Storage Read with custom ca_pem completes TLS handshake and reaches gRPC status 12.
    let mut ca_cfg = BigQueryClientConfig::new("p1");
    ca_cfg.storage_endpoint = format!("https://127.0.0.1:{}", addr.port());
    ca_cfg.ca_pem = Some(ca_pem.clone());
    ca_cfg.job_timeout_ms = Some(2_000);
    ca_cfg
        .auth_options
        .insert("access_token".to_string(), "test-token".to_string());
    let ca_client = BigQueryClient::new(ca_cfg).expect("ca client");
    let read_res = ca_client
        .read_table_stream("p1", "d1", "t1", BigQueryReadStreamOptions::default())
        .await;
    match read_res {
        Err(BigQueryError::Client(err)) => {
            let info = vertebra_db::gcp::gax_error_info(&err);
            assert_eq!(
                info.code, 12,
                "expected gRPC UNIMPLEMENTED (12), got {info:?}"
            );
            assert!(
                info.message.contains("loopback-tls-verified"),
                "expected 'loopback-tls-verified' in gRPC error message, got {info:?}"
            );
        }
        Err(other) => {
            panic!("expected BigQueryError::Client with gRPC status 12, got {other:?}")
        }
        Ok(_) => panic!("stub returns gRPC UNIMPLEMENTED after TLS handshake"),
    }
    assert!(
        trusted_rx.await.expect("trusted handshake signal"),
        "Storage Read gRPC client with ca_pem must complete TLS handshake"
    );

    // 2. Storage Write with custom ca_pem on HTTPS fails closed due to upstream Write::builder() gap.
    let schema = test_stream_schema();
    let b1 = test_stream_batch(&schema, &[1], &[Some("a")]);
    let mut ipc = Vec::new();
    {
        let mut w = StreamWriter::try_new(&mut ipc, schema.as_ref()).expect("writer");
        w.write(&b1).expect("write");
        w.finish().expect("finish");
    }
    let write_ca_err = ca_client
        .append_arrow_stream("projects/p1/datasets/d1/tables/t1", &ipc, "_default")
        .await
        .expect_err("Storage Write with ca_pem must fail closed");
    assert!(
        matches!(write_ca_err, BigQueryError::InvalidArgument(ref msg) if msg.contains("ca_pem") && msg.contains("Write::builder")),
        "unexpected error: {write_ca_err:?}"
    );

    // 3. Storage Read WITHOUT ca_pem fails TLS verification against self-signed cert.
    let mut no_ca_cfg = BigQueryClientConfig::new("p1");
    no_ca_cfg.storage_endpoint = format!("https://127.0.0.1:{}", addr.port());
    no_ca_cfg.job_timeout_ms = Some(500);
    no_ca_cfg
        .auth_options
        .insert("access_token".to_string(), "test-token".to_string());
    let no_ca_client = BigQueryClient::new(no_ca_cfg).expect("no-ca client");
    assert!(
        no_ca_client
            .read_table_stream("p1", "d1", "t1", BigQueryReadStreamOptions::default())
            .await
            .is_err(),
        "Storage Read gRPC client without ca_pem must fail TLS verification"
    );
    assert!(
        untrusted_rx.await.expect("untrusted handshake signal"),
        "Storage Read gRPC client without ca_pem must reject untrusted self-signed cert"
    );
    server_task.abort();

    // 4. tls_profile = Strict fails closed on both Storage Read and Storage Write.
    let mut strict_cfg = BigQueryClientConfig::new("p1");
    strict_cfg.tls_profile = TlsProfile::Strict;
    strict_cfg.ca_pem = Some(ca_pem);
    strict_cfg
        .auth_options
        .insert("access_token".to_string(), "test-token".to_string());
    let strict_client = BigQueryClient::new(strict_cfg).expect("strict client");

    let strict_read_err = match strict_client
        .read_table_stream("p1", "d1", "t1", BigQueryReadStreamOptions::default())
        .await
    {
        Ok(_) => panic!("strict profile must fail closed on Storage Read"),
        Err(err) => err,
    };
    assert!(
        matches!(strict_read_err, BigQueryError::InvalidArgument(ref msg) if msg.contains("strict")),
        "unexpected strict read error: {strict_read_err:?}"
    );

    let strict_write_err = strict_client
        .append_arrow_stream("projects/p1/datasets/d1/tables/t1", &ipc, "_default")
        .await
        .expect_err("strict profile must fail closed on Storage Write");
    assert!(
        matches!(strict_write_err, BigQueryError::InvalidArgument(ref msg) if msg.contains("strict")),
        "unexpected strict write error: {strict_write_err:?}"
    );
}

#[tokio::test]
async fn submit_query_job_and_wait_polls_jobs_get_without_draining_query_results() {
    let (addr, recorded) = serve_json_routes(vec![
        (
            "POST",
            "/bigquery/v2/projects/proj/jobs",
            200,
            json!({
                "jobReference": { "projectId": "proj", "jobId": "job-poll-1", "location": "US" },
                "status": { "state": "RUNNING" }
            }),
        ),
        (
            "GET",
            "/bigquery/v2/projects/proj/jobs/job-poll-1",
            200,
            json!({
                "jobReference": { "projectId": "proj", "jobId": "job-poll-1", "location": "US" },
                "status": { "state": "RUNNING" }
            }),
        ),
        (
            "GET",
            "/bigquery/v2/projects/proj/jobs/job-poll-1",
            200,
            json!({
                "jobReference": { "projectId": "proj", "jobId": "job-poll-1", "location": "US" },
                "configuration": {
                    "query": {
                        "destinationTable": {
                            "projectId": "proj",
                            "datasetId": "_anon_ds",
                            "tableId": "anon_tbl_42"
                        }
                    }
                },
                "status": { "state": "DONE" }
            }),
        ),
    ])
    .await;

    let mut cfg = BigQueryClientConfig::new("proj");
    cfg.location = Some("US".to_string());
    cfg.rest_endpoint = format!("http://{addr}");
    let client = BigQueryClient::new(cfg).expect("client");

    let dest = client
        .submit_query_job_and_wait(
            "SELECT * FROM analytics.big_table",
            &[],
            &BigQueryQueryOptions::default(),
        )
        .await
        .expect("submit_query_job_and_wait");

    assert_eq!(
        dest,
        DestinationTableRef {
            project_id: "proj".to_string(),
            dataset_id: "_anon_ds".to_string(),
            table_id: "anon_tbl_42".to_string(),
            job_id: Some("job-poll-1".to_string()),
            location: Some("US".to_string()),
        }
    );
    assert_eq!(
        dest.table_resource(),
        "projects/proj/datasets/_anon_ds/tables/anon_tbl_42"
    );

    let targets = recorded.lock().unwrap().clone();
    assert_eq!(targets.len(), 3);
    assert_eq!(targets[0], "/bigquery/v2/projects/proj/jobs");
    assert_eq!(
        targets[1],
        "/bigquery/v2/projects/proj/jobs/job-poll-1?location=US"
    );
    assert_eq!(
        targets[2],
        "/bigquery/v2/projects/proj/jobs/job-poll-1?location=US"
    );
    assert!(
        !targets.iter().any(|t| t.contains("/queries/")),
        "submit_query_job_and_wait must never hit /queries/: {targets:?}"
    );

    // dry_run=true must be rejected locally.
    let dry_err = client
        .submit_query_job_and_wait(
            "SELECT 1",
            &[],
            &BigQueryQueryOptions {
                dry_run: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("dry_run must fail");
    assert!(matches!(dry_err, BigQueryError::InvalidArgument(_)));
}

#[tokio::test]
async fn submit_query_job_and_wait_handles_immediate_done_error_result_and_timeout() {
    let (addr, recorded) = serve_json_routes(vec![
        (
            "POST",
            "/bigquery/v2/projects/proj/jobs",
            200,
            json!({
                "jobReference": { "projectId": "proj", "jobId": "job-fast", "location": "US" },
                "configuration": {
                    "query": {
                        "destinationTable": {
                            "projectId": "proj",
                            "datasetId": "_anon",
                            "tableId": "fast_tbl"
                        }
                    }
                },
                "status": { "state": "DONE" }
            }),
        ),
        (
            "POST",
            "/bigquery/v2/projects/proj/jobs",
            200,
            json!({
                "jobReference": { "projectId": "proj", "jobId": "job-err", "location": "US" },
                "status": { "state": "RUNNING" }
            }),
        ),
        (
            "GET",
            "/bigquery/v2/projects/proj/jobs/job-err",
            200,
            json!({
                "jobReference": { "projectId": "proj", "jobId": "job-err", "location": "US" },
                "status": {
                    "state": "DONE",
                    "errorResult": { "reason": "invalidQuery", "message": "Bad column" }
                }
            }),
        ),
        (
            "POST",
            "/bigquery/v2/projects/proj/jobs",
            200,
            json!({
                "jobReference": { "projectId": "proj", "jobId": "job-slow", "location": "US" },
                "status": { "state": "RUNNING" }
            }),
        ),
        (
            "GET",
            "/bigquery/v2/projects/proj/jobs/job-slow",
            200,
            json!({
                "jobReference": { "projectId": "proj", "jobId": "job-slow", "location": "US" },
                "status": { "state": "RUNNING" }
            }),
        ),
    ])
    .await;

    let mut cfg = BigQueryClientConfig::new("proj");
    cfg.rest_endpoint = format!("http://{addr}");
    let client = BigQueryClient::new(cfg).expect("client");

    // Immediate DONE skips jobs.get entirely.
    let fast = client
        .submit_query_job_and_wait("SELECT 1", &[], &BigQueryQueryOptions::default())
        .await
        .expect("immediate done");
    assert_eq!(fast.table_id, "fast_tbl");
    assert_eq!(recorded.lock().unwrap().len(), 1);

    // errorResult on jobs.get surfaces BigQueryError::Api.
    let err = client
        .submit_query_job_and_wait("SELECT bad", &[], &BigQueryQueryOptions::default())
        .await
        .expect_err("errorResult must fail");
    assert!(matches!(
        err,
        BigQueryError::Api {
            status: 400,
            ref message,
            ref reason,
            ..
        } if message == "Bad column" && reason.as_deref() == Some("invalidQuery")
    ));

    // Tight job_timeout_ms produces DEADLINE_EXCEEDED (HTTP 504).
    let timeout_err = client
        .submit_query_job_and_wait(
            "SELECT slow",
            &[],
            &BigQueryQueryOptions {
                job_timeout_ms: Some(15),
                ..Default::default()
            },
        )
        .await
        .expect_err("timeout must fail");
    assert!(matches!(
        timeout_err,
        BigQueryError::Api {
            status: 504,
            ref canonical_status,
            ..
        } if canonical_status.as_deref() == Some("DEADLINE_EXCEEDED")
    ));
}

#[tokio::test]
async fn cancel_job_url_encodes_parameters_and_validates_inputs() {
    let (addr, recorded) = serve_json_routes(vec![
        (
            "POST",
            "/bigquery/v2/projects/proj/jobs/",
            200,
            json!({
                "kind": "bigquery#jobCancelResponse",
                "job": {
                    "jobReference": {
                        "projectId": "proj",
                        "jobId": "job/42",
                        "location": "asia northeast1"
                    },
                    "status": { "state": "DONE" }
                }
            }),
        ),
        (
            "POST",
            "/bigquery/v2/projects/proj/jobs/",
            404,
            json!({
                "error": {
                    "code": 404,
                    "message": "Not found: Job proj:missing",
                    "status": "NOT_FOUND"
                }
            }),
        ),
    ])
    .await;

    let mut cfg = BigQueryClientConfig::new("proj");
    cfg.location = Some("EU".to_string());
    cfg.rest_endpoint = format!("http://{addr}");
    let client = BigQueryClient::new(cfg).expect("client");

    let cancelled = client
        .cancel_job("proj", Some("asia northeast1"), "job/42")
        .await
        .expect("cancel_job succeeds");
    assert_eq!(
        cancelled,
        BigQueryCancelJobResult {
            project_id: "proj".to_string(),
            job_id: "job/42".to_string(),
            location: Some("asia northeast1".to_string()),
            state: "DONE".to_string(),
        }
    );

    let targets = recorded.lock().unwrap().clone();
    assert_eq!(
        targets[0],
        "/bigquery/v2/projects/proj/jobs/job%2F42/cancel?location=asia+northeast1"
    );

    let not_found = client
        .cancel_job("", None, "missing")
        .await
        .expect_err("404 must propagate");
    assert!(matches!(
        not_found,
        BigQueryError::Api {
            status: 404,
            ref canonical_status,
            ..
        } if canonical_status.as_deref() == Some("NOT_FOUND")
    ));
    assert_eq!(
        recorded.lock().unwrap()[1],
        "/bigquery/v2/projects/proj/jobs/missing/cancel?location=EU"
    );

    let empty_err = client
        .cancel_job("proj", None, "   ")
        .await
        .expect_err("empty job_id must fail");
    assert!(matches!(empty_err, BigQueryError::InvalidArgument(_)));

    for bad_seg in [".", ".."] {
        let bad_job = client
            .cancel_job("proj", None, bad_seg)
            .await
            .expect_err("dot segment job_id must fail");
        assert!(
            matches!(bad_job, BigQueryError::InvalidArgument(_)),
            "expected InvalidArgument for job_id {bad_seg:?}, got {bad_job:?}"
        );
        let bad_proj = client
            .cancel_job(bad_seg, None, "job-1")
            .await
            .expect_err("dot segment project_id must fail");
        assert!(
            matches!(bad_proj, BigQueryError::InvalidArgument(_)),
            "expected InvalidArgument for project_id {bad_seg:?}, got {bad_proj:?}"
        );
    }

    client.close();
    let closed_err = client
        .cancel_job("proj", None, "job-1")
        .await
        .expect_err("closed client must fail");
    assert!(matches!(closed_err, BigQueryError::InvalidArgument(_)));
}

#[tokio::test]
async fn cancel_job_overrides_routing_header_for_target_project() {
    let captured_headers: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured_headers);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let io = TokioIo::new(stream);
            let svc = service_fn(move |req: Request<Incoming>| {
                let cap = Arc::clone(&cap_clone);
                async move {
                    let hdrs = req
                        .headers()
                        .iter()
                        .map(|(k, v)| {
                            (
                                k.as_str().to_string(),
                                v.to_str().unwrap_or_default().to_string(),
                            )
                        })
                        .collect::<Vec<_>>();
                    *cap.lock().await = hdrs;
                    let _ = req.into_body().collect().await;
                    let resp_json = json!({
                        "kind": "bigquery#jobCancelResponse",
                        "job": {
                            "jobReference": {
                                "projectId": "other-proj",
                                "jobId": "job-99",
                                "location": "US"
                            },
                            "status": { "state": "DONE" }
                        }
                    });
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(resp_json.to_string())))
                            .unwrap(),
                    )
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await;
        }
    });

    let mut cfg = BigQueryClientConfig::new("default-proj");
    cfg.rest_endpoint = format!("http://{addr}");
    let client = BigQueryClient::new(cfg).expect("client");

    let cancelled = client
        .cancel_job("other-proj", Some("US"), "job-99")
        .await
        .expect("cancel_job succeeds");
    assert_eq!(cancelled.project_id, "other-proj");

    let hdrs = captured_headers.lock().await;
    assert!(
        hdrs.iter()
            .any(|(k, v)| k == "x-goog-request-params" && v == "project_id=other-proj"),
        "expected overridden x-goog-request-params header in {hdrs:?}"
    );
}
