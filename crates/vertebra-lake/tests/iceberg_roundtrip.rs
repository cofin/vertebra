//! Integration tests for Apache Iceberg storage & REST catalogs, Avro manifests, pruning,
//! time travel, position deletes, and optimistic commit conflicts.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use _lake::catalog::{
    LakeCatalog, LakeTable, PartitionField, PartitionSpec, PartitionTransform, TableIdentifier,
};
use _lake::error::LakeError;
use _lake::iceberg::{
    DataFileContent, FieldSummary, IcebergDataFile, IcebergPartitionSpec, IcebergRestAuth,
    IcebergRestCatalog, IcebergRestCatalogConfig, IcebergSnapshot, IcebergStorageCatalog,
    IcebergTableMetadata, ManifestEntry, ManifestListEntry, ManifestStatus, SnapshotLogEntry,
    SnapshotRef, arrow_schema_to_iceberg, decode_iceberg_single_value, encode_iceberg_single_value,
    iceberg_schema_to_arrow, read_manifest, read_manifest_list, write_manifest,
    write_manifest_list,
};
use _lake::parquet_io::{ParquetWriteOptions, write_parquet_to_storage};
use _lake::scan::{ScalarValue, ScanFilter};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use vertebra_db::ArrowStreamSourceExt;
use vertebra_storage::signing::AwsSigV4HeaderConfig;
use vertebra_storage::store::{BackendConfig, ObjectStoreEngine};

fn events_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, true),
    ]))
}

fn events_batch(schema: &SchemaRef, ids: &[i64], region: &str, amounts: &[i64]) -> RecordBatch {
    let regions: Vec<&str> = vec![region; ids.len()];
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(regions)),
            Arc::new(Int64Array::from(amounts.to_vec())),
        ],
    )
    .unwrap()
}

async fn collect_ids(
    table: Arc<dyn LakeTable>,
    filter: Option<ScanFilter>,
    snapshot_id: Option<i64>,
    as_of_ts: Option<i64>,
) -> Vec<i64> {
    let mut builder = _lake::TableScanBuilder::new(table).select_columns(vec!["id".to_string()]);
    if let Some(f) = filter {
        builder = builder.filter(f);
    }
    if let Some(sid) = snapshot_id {
        builder = builder.snapshot_id(sid);
    }
    if let Some(ts) = as_of_ts {
        builder = builder.as_of_timestamp_ms(ts);
    }
    let mut stream = builder.to_arrow_stream().await.unwrap();
    let mut out = Vec::new();
    while let Some(res) = stream.next_batch().await {
        let batch = res.unwrap();
        let col = batch.column(0).as_primitive::<Int64Type>();
        for i in 0..col.len() {
            out.push(col.value(i));
        }
    }
    out.sort_unstable();
    out
}

#[tokio::test]
async fn storage_catalog_roundtrip_pruning_timetravel_and_conflict() {
    let tmp = tempfile::tempdir().unwrap();
    let cases = [
        (
            "memory://warehouse".to_string(),
            Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap()),
        ),
        (
            format!("file://{}", tmp.path().display()),
            Arc::new(
                ObjectStoreEngine::new(BackendConfig::Local {
                    root: tmp.path().to_string_lossy().into_owned(),
                })
                .unwrap(),
            ),
        ),
    ];

    for (warehouse_uri, store) in cases {
        let catalog = IcebergStorageCatalog::from_store(warehouse_uri, Arc::clone(&store));
        catalog
            .create_namespace(&["analytics".to_string()], HashMap::new())
            .await
            .unwrap();
        let namespaces = catalog.list_namespaces(None).await.unwrap();
        assert!(namespaces.contains(&vec!["analytics".to_string()]));

        let schema = events_schema();
        let part_spec = PartitionSpec {
            spec_id: 0,
            fields: vec![PartitionField {
                source_id: 2,
                field_id: 1000,
                name: "region".to_string(),
                transform: PartitionTransform::Identity,
            }],
        };
        let table_id = TableIdentifier::parse("analytics.orders").unwrap();
        let table_a = catalog
            .create_table(
                &table_id,
                Arc::clone(&schema),
                Some(part_spec),
                HashMap::new(),
            )
            .await
            .unwrap();
        let tables = catalog
            .list_tables(&["analytics".to_string()])
            .await
            .unwrap();
        assert_eq!(tables, vec![table_id.clone()]);

        // Stale reader handle opened before any append.
        let stale_writer = catalog.load_table(&table_id).await.unwrap();

        // Append S1 (region = us-east, ids 1..=3).
        let s1 = table_a
            .append_batches(vec![events_batch(
                &schema,
                &[1, 2, 3],
                "us-east",
                &[10, 20, 30],
            )])
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let between_ts = chrono::Utc::now().timestamp_millis();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        // Append S2 (region = eu-west, ids 101..=103).
        let s2 = table_a
            .append_batches(vec![events_batch(
                &schema,
                &[101, 102, 103],
                "eu-west",
                &[1000, 2000, 3000],
            )])
            .await
            .unwrap();
        assert!(s2.snapshot_id > s1.snapshot_id);
        assert_eq!(s2.parent_snapshot_id, Some(s1.snapshot_id));

        // Full current scan returns both snapshots.
        assert_eq!(
            collect_ids(Arc::clone(&table_a), None, None, None).await,
            vec![1, 2, 3, 101, 102, 103]
        );

        // Time travel to S1 by snapshot_id and by as_of_timestamp_ms.
        assert_eq!(
            collect_ids(Arc::clone(&table_a), None, Some(s1.snapshot_id), None).await,
            vec![1, 2, 3]
        );
        assert_eq!(
            collect_ids(Arc::clone(&table_a), None, None, Some(between_ts)).await,
            vec![1, 2, 3]
        );

        // Pruning by region partition + id metrics skips S1's file completely.
        let pred = ScanFilter::Eq {
            column: "region".to_string(),
            value: ScalarValue::String("eu-west".to_string()),
        };
        let plan = table_a
            .plan_scan(&_lake::ScanRequest {
                filter: Some(pred.clone()),
                batch_size: 16,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            plan.files.len(),
            1,
            "partition/metrics pruning must keep only 1 file"
        );
        assert_eq!(
            collect_ids(Arc::clone(&table_a), Some(pred), None, None).await,
            vec![101, 102, 103]
        );

        // Concurrent commit from stale metadata handle must fail closed with Conflict.
        let err = stale_writer
            .append_batches(vec![events_batch(&schema, &[999], "ap-south", &[50])])
            .await
            .unwrap_err();
        assert!(
            matches!(err, LakeError::Conflict(_)),
            "stale storage commit must return LakeError::Conflict, got {err:?}"
        );
        assert_eq!(stale_writer.current_snapshot(), None);

        // Unknown snapshot / pre-history timestamp returns NotFound.
        let nf = _lake::TableScanBuilder::new(Arc::clone(&table_a))
            .snapshot_id(999_999)
            .to_arrow_stream()
            .await
            .err()
            .unwrap();
        assert!(matches!(nf, LakeError::NotFound(_)));
    }
}

#[tokio::test]
async fn avro_manifest_fidelity_and_v2_position_deletes() {
    let mut uuid_meta = HashMap::new();
    uuid_meta.insert("ARROW:extension:name".to_string(), "arrow.uuid".to_string());
    let rich_schema = Arc::new(Schema::new(vec![
        Field::new("i32_col", DataType::Int32, false),
        Field::new("i64_col", DataType::Int64, false),
        Field::new("dec_col", DataType::Decimal128(10, 2), false),
        Field::new("date_col", DataType::Date32, false),
        Field::new(
            "ts_col",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("str_col", DataType::Utf8, false),
        Field::new("uuid_col", DataType::FixedSizeBinary(16), false).with_metadata(uuid_meta),
    ]));
    let ib_schema = arrow_schema_to_iceberg(&rich_schema, 1).unwrap();
    let roundtripped_arrow = iceberg_schema_to_arrow(&ib_schema).unwrap();
    assert_eq!(roundtripped_arrow.fields().len(), 7);

    let uuid_bytes = *uuid::Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7")
        .unwrap()
        .as_bytes();
    let scalars = vec![
        (1, DataType::Int32, ScalarValue::Int32(42)),
        (2, DataType::Int64, ScalarValue::Int64(9_000_000_000)),
        (
            3,
            DataType::Decimal128(10, 2),
            ScalarValue::Decimal128 {
                value: 1420,
                precision: 10,
                scale: 2,
            },
        ),
        (4, DataType::Date32, ScalarValue::Date32(17_486)),
        (
            5,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            ScalarValue::TimestampMicros(1_510_871_468_000_000),
        ),
        (
            6,
            DataType::Utf8,
            ScalarValue::String("iceberg".to_string()),
        ),
        (
            7,
            DataType::FixedSizeBinary(16),
            ScalarValue::Uuid(uuid_bytes),
        ),
    ];

    let mut lower_bounds = HashMap::new();
    let mut upper_bounds = HashMap::new();
    for (fid, dt, sc) in &scalars {
        let encoded = encode_iceberg_single_value(sc);
        let decoded = decode_iceberg_single_value(&encoded, dt).unwrap();
        assert_eq!(&decoded, sc);
        lower_bounds.insert(*fid, encoded.clone());
        upper_bounds.insert(*fid, encoded);
    }

    let spec = IcebergPartitionSpec::default();
    let entry = ManifestEntry {
        status: ManifestStatus::Added,
        snapshot_id: Some(100),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        data_file: IcebergDataFile {
            content: DataFileContent::Data,
            file_path: "data/f1.parquet".to_string(),
            file_format: "PARQUET".to_string(),
            partition: HashMap::new(),
            record_count: 5,
            file_size_in_bytes: 1024,
            column_sizes: HashMap::from([(1, 128)]),
            value_counts: HashMap::from([(1, 5)]),
            null_value_counts: HashMap::from([(1, 0)]),
            nan_value_counts: HashMap::new(),
            lower_bounds: lower_bounds.clone(),
            upper_bounds: upper_bounds.clone(),
            equality_ids: Vec::new(),
            sort_order_id: Some(0),
        },
    };
    let m_bytes = write_manifest(&ib_schema, &spec, std::slice::from_ref(&entry), 2).unwrap();
    let m_back = read_manifest(&m_bytes).unwrap();
    assert_eq!(m_back.len(), 1);
    assert_eq!(m_back[0].data_file.lower_bounds, lower_bounds);
    assert_eq!(m_back[0].data_file.upper_bounds, upper_bounds);

    let ml_entry = ManifestListEntry {
        manifest_path: "metadata/m0.avro".to_string(),
        manifest_length: m_bytes.len() as i64,
        partition_spec_id: 0,
        content: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 100,
        added_files_count: 1,
        existing_files_count: 0,
        deleted_files_count: 0,
        added_rows_count: 5,
        existing_rows_count: 0,
        deleted_rows_count: 0,
        partitions: vec![FieldSummary {
            contains_null: false,
            contains_nan: Some(false),
            lower_bound: Some(encode_iceberg_single_value(&ScalarValue::Int32(1))),
            upper_bound: Some(encode_iceberg_single_value(&ScalarValue::Int32(5))),
        }],
    };
    let ml_bytes = write_manifest_list(std::slice::from_ref(&ml_entry), 2).unwrap();
    let ml_back = read_manifest_list(&ml_bytes).unwrap();
    assert_eq!(ml_back, vec![ml_entry]);

    // End-to-end v2 position-delete filtering on IcebergTable.
    let store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
    let catalog = IcebergStorageCatalog::from_store("memory://wh", Arc::clone(&store));
    let schema = events_schema();
    let table_id = TableIdentifier::parse("db.pos_del").unwrap();
    let table = catalog
        .create_iceberg_table(&table_id, Arc::clone(&schema), None, HashMap::new())
        .await
        .unwrap();
    let _ = table
        .append_batches(vec![events_batch(
            &schema,
            &[10, 20, 30, 40, 50],
            "us",
            &[1, 2, 3, 4, 5],
        )])
        .await
        .unwrap();

    // Find the committed data file path and write a position-delete Parquet file deleting rows 1 and 3 (ids 20 and 40).
    let (_, _, data_files, _) = table.read_snapshot_files(None).await.unwrap();
    assert_eq!(data_files.len(), 1);
    let data_file_path = data_files[0].1.file_path.clone();

    let del_schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let del_batch = RecordBatch::try_new(
        Arc::clone(&del_schema),
        vec![
            Arc::new(StringArray::from(vec![
                data_file_path.as_str(),
                data_file_path.as_str(),
            ])),
            Arc::new(Int64Array::from(vec![1_i64, 3_i64])),
        ],
    )
    .unwrap();
    let del_written = write_parquet_to_storage(
        &store,
        "db/pos_del/data/pos-deletes-1.parquet",
        &del_schema,
        &[del_batch],
        &ParquetWriteOptions::default(),
    )
    .await
    .unwrap();
    let del_df = IcebergDataFile {
        content: DataFileContent::PositionDeletes,
        file_path: format!("memory://wh/{}", del_written.path),
        file_format: "PARQUET".to_string(),
        partition: HashMap::new(),
        record_count: 2,
        file_size_in_bytes: del_written.file_size_bytes as i64,
        column_sizes: HashMap::new(),
        value_counts: HashMap::new(),
        null_value_counts: HashMap::new(),
        nan_value_counts: HashMap::new(),
        lower_bounds: HashMap::new(),
        upper_bounds: HashMap::new(),
        equality_ids: Vec::new(),
        sort_order_id: None,
    };
    let _ = table
        .commit_existing_files(Vec::new(), vec![del_df], "delete")
        .await
        .unwrap();

    let remaining = collect_ids(table, None, None, None).await;
    assert_eq!(remaining, vec![10, 30, 50]);
}

struct MockRestState {
    namespaces: Vec<Vec<String>>,
    tables: HashMap<String, IcebergTableMetadata>,
    oauth_calls: usize,
    saw_sigv4_header: bool,
    vended_config: HashMap<String, String>,
}

async fn handle_mock_rest(
    req: Request<Incoming>,
    state: Arc<Mutex<MockRestState>>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let auth_header = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    if auth_header.starts_with("AWS4-HMAC-SHA256") {
        state.lock().unwrap().saw_sigv4_header = true;
    }
    let body_bytes = req.into_body().collect().await.unwrap().to_bytes();

    if method == Method::POST && path == "/v1/oauth/tokens" {
        state.lock().unwrap().oauth_calls += 1;
        let payload = serde_json::json!({
            "access_token": "mock-oauth-token-123",
            "token_type": "bearer",
            "expires_in": 3600
        });
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .body(Full::new(Bytes::from(payload.to_string())))
            .unwrap());
    }

    if method == Method::GET && path == "/v1/config" {
        let payload = serde_json::json!({
            "defaults": { "prefix": "polaris" },
            "overrides": {}
        });
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .body(Full::new(Bytes::from(payload.to_string())))
            .unwrap());
    }

    if method == Method::GET && path == "/v1/polaris/namespaces" {
        let ns = state.lock().unwrap().namespaces.clone();
        let payload = serde_json::json!({ "namespaces": ns });
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .body(Full::new(Bytes::from(payload.to_string())))
            .unwrap());
    }

    if method == Method::POST && path == "/v1/polaris/namespaces" {
        let v: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        let ns: Vec<String> = serde_json::from_value(v["namespace"].clone()).unwrap();
        state.lock().unwrap().namespaces.push(ns.clone());
        let payload = serde_json::json!({ "namespace": ns, "properties": {} });
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .body(Full::new(Bytes::from(payload.to_string())))
            .unwrap());
    }

    if let Some(rest) = path.strip_prefix("/v1/polaris/namespaces/") {
        if let Some(ns_part) = rest.strip_suffix("/tables") {
            if method == Method::GET {
                let tables: Vec<serde_json::Value> = state
                    .lock()
                    .unwrap()
                    .tables
                    .keys()
                    .filter_map(|k| {
                        let (ns, name) = k.split_once('.')?;
                        (ns == ns_part)
                            .then(|| serde_json::json!({ "namespace": [ns], "name": name }))
                    })
                    .collect();
                let payload = serde_json::json!({ "identifiers": tables });
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(payload.to_string())))
                    .unwrap());
            }
            if method == Method::POST {
                let v: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
                let name = v["name"].as_str().unwrap().to_string();
                let ib_schema = serde_json::from_value(v["schema"].clone()).unwrap();
                let arrow_schema = iceberg_schema_to_arrow(&ib_schema).unwrap();
                let meta = IcebergTableMetadata::new_v2(
                    format!("memory://wh/{ns_part}/{name}"),
                    &arrow_schema,
                    None,
                    HashMap::new(),
                )
                .unwrap();
                let mut guard = state.lock().unwrap();
                guard
                    .tables
                    .insert(format!("{ns_part}.{name}"), meta.clone());
                let payload = serde_json::json!({
                    "metadata": meta,
                    "config": guard.vended_config,
                });
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(payload.to_string())))
                    .unwrap());
            }
        } else if let Some((ns_part, tbl_name)) = rest.split_once("/tables/") {
            let key = format!("{ns_part}.{tbl_name}");
            if method == Method::GET {
                let guard = state.lock().unwrap();
                if let Some(meta) = guard.tables.get(&key) {
                    let payload = serde_json::json!({
                        "metadata": meta,
                        "config": guard.vended_config,
                    });
                    return Ok(Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from(payload.to_string())))
                        .unwrap());
                }
                return Ok(Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Full::new(Bytes::from(
                        r#"{"error":{"message":"not found"}}"#,
                    )))
                    .unwrap());
            }
            if method == Method::POST {
                let req_json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
                let mut guard = state.lock().unwrap();
                let Some(meta) = guard.tables.get_mut(&key) else {
                    return Ok(Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Full::new(Bytes::from(
                            r#"{"error":{"message":"not found"}}"#,
                        )))
                        .unwrap());
                };
                if let Some(reqs) = req_json["requirements"].as_array() {
                    for r in reqs {
                        if r["type"].as_str() == Some("assert-ref-snapshot-id") {
                            let expected = r["snapshot-id"].as_i64();
                            if expected != meta.current_snapshot_id {
                                return Ok(Response::builder()
                                    .status(StatusCode::CONFLICT)
                                    .body(Full::new(Bytes::from(
                                        r#"{"error":{"message":"stale snapshot ref"}}"#,
                                    )))
                                    .unwrap());
                            }
                        }
                    }
                }
                if let Some(updates) = req_json["updates"].as_array() {
                    for u in updates {
                        match u["action"].as_str() {
                            Some("add-snapshot") => {
                                let snap: IcebergSnapshot =
                                    serde_json::from_value(u["snapshot"].clone()).unwrap();
                                meta.last_sequence_number =
                                    meta.last_sequence_number.max(snap.sequence_number);
                                meta.last_updated_ms = snap.timestamp_ms;
                                meta.snapshots.push(snap);
                            }
                            Some("set-snapshot-ref") => {
                                let sid = u["snapshot-id"].as_i64().unwrap();
                                meta.current_snapshot_id = Some(sid);
                                meta.snapshot_log.push(SnapshotLogEntry {
                                    timestamp_ms: meta.last_updated_ms,
                                    snapshot_id: sid,
                                });
                                meta.refs.insert(
                                    "main".to_string(),
                                    SnapshotRef {
                                        snapshot_id: sid,
                                        ref_type: "branch".to_string(),
                                    },
                                );
                            }
                            _ => {}
                        }
                    }
                }
                let payload = serde_json::json!({ "metadata": meta });
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(payload.to_string())))
                    .unwrap());
            }
            if method == Method::DELETE {
                let removed = state.lock().unwrap().tables.remove(&key).is_some();
                let status = if removed {
                    StatusCode::NO_CONTENT
                } else {
                    StatusCode::NOT_FOUND
                };
                return Ok(Response::builder()
                    .status(status)
                    .body(Full::new(Bytes::new()))
                    .unwrap());
            }
        }
    }

    Ok(Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(Full::new(Bytes::from(
            r#"{"error":{"message":"unknown route"}}"#,
        )))
        .unwrap())
}

#[tokio::test]
async fn rest_catalog_mock_server_oauth2_sigv4_commits_and_409_conflict() {
    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(l) => l,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
            // Sandboxed environment prohibits loopback socket binding.
            return;
        }
        Err(err) => panic!("failed to bind loopback mock REST listener: {err}"),
    };
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(MockRestState {
        namespaces: Vec::new(),
        tables: HashMap::new(),
        oauth_calls: 0,
        saw_sigv4_header: false,
        vended_config: HashMap::from([(
            "s3.access-key-id".to_string(),
            "ASIA_VENDED_KEY".to_string(),
        )]),
    }));
    let server_state = Arc::clone(&state);
    let server_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&server_state);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        io,
                        service_fn(move |req| handle_mock_rest(req, Arc::clone(&st))),
                    )
                    .await;
            });
        }
    });

    let shared_store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
    let catalog = IcebergRestCatalog::new(IcebergRestCatalogConfig {
        uri: format!("http://{addr}"),
        warehouse: Some("wh1".to_string()),
        prefix: None,
        auth: IcebergRestAuth::OAuth2ClientCredentials {
            client_id: "cid".to_string(),
            client_secret: "csecret".to_string(),
            scope: Some("PRINCIPAL_ROLE:ALL".to_string()),
            token_url: None,
        },
        storage_options: HashMap::new(),
        headers: HashMap::new(),
        timeout_secs: Some(10),
    })
    .unwrap()
    .with_store_override(Arc::clone(&shared_store));

    catalog
        .create_namespace(&["sales".to_string()], HashMap::new())
        .await
        .unwrap();
    assert_eq!(state.lock().unwrap().oauth_calls, 1);

    let schema = events_schema();
    let table_id = TableIdentifier::parse("sales.txns").unwrap();
    let table = catalog
        .create_table(&table_id, Arc::clone(&schema), None, HashMap::new())
        .await
        .unwrap();
    let stale_handle = catalog.load_table(&table_id).await.unwrap();

    let s1 = table
        .append_batches(vec![events_batch(&schema, &[1, 2], "us", &[10, 20])])
        .await
        .unwrap();
    let _s2 = table
        .append_batches(vec![events_batch(&schema, &[3, 4], "eu", &[30, 40])])
        .await
        .unwrap();

    assert_eq!(
        collect_ids(Arc::clone(&table), None, None, None).await,
        vec![1, 2, 3, 4]
    );
    assert_eq!(
        collect_ids(Arc::clone(&table), None, Some(s1.snapshot_id), None).await,
        vec![1, 2]
    );

    // Stale commit must receive HTTP 409 -> LakeError::Conflict.
    let conflict = stale_handle
        .append_batches(vec![events_batch(&schema, &[99], "ap", &[99])])
        .await
        .unwrap_err();
    assert!(matches!(conflict, LakeError::Conflict(_)));

    // Verify SigV4 signing attaches AWS4-HMAC-SHA256 Authorization header.
    let sigv4_cat = IcebergRestCatalog::new(IcebergRestCatalogConfig {
        uri: format!("http://{addr}"),
        warehouse: Some("wh1".to_string()),
        prefix: Some("polaris".to_string()),
        auth: IcebergRestAuth::SigV4(AwsSigV4HeaderConfig {
            service: "glue".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: None,
        }),
        storage_options: HashMap::new(),
        headers: HashMap::new(),
        timeout_secs: Some(10),
    })
    .unwrap();
    let _ = sigv4_cat.list_namespaces(None).await.unwrap();
    assert!(state.lock().unwrap().saw_sigv4_header);

    server_task.abort();
}

#[test]
fn path_traversal_cross_scheme_and_prefix_escapes_rejected() {
    use _lake::iceberg::normalize_object_key;

    let file_root = "file:///tmp/wh";
    assert_eq!(
        normalize_object_key(file_root, "file:///tmp/wh/analytics/orders/data/a.parquet").unwrap(),
        "analytics/orders/data/a.parquet"
    );
    for bad in [
        "file:///tmp/wh2/analytics/a.parquet",
        "file:///tmp/wh/../etc/passwd",
        "file:///tmp/wh/%2e%2e/secret",
        "file:///tmp/wh/.%2e/secret",
        "file:///tmp/wh/%2e./secret",
        "file:///tmp/wh/a/./b.parquet",
        "file:///tmp/wh/a\\b.parquet",
        "file:///tmp/wh/a.parquet\0x",
        "file:///tmp/wh/a.parquet?foo=1",
        "file:///tmp/wh/a.parquet#frag",
        "s3://bucket/wh/a.parquet",
        "/tmp/wh2/a.parquet",
        "/etc/passwd",
    ] {
        assert!(
            matches!(
                normalize_object_key(file_root, bad),
                Err(LakeError::InvalidInput(_))
            ),
            "expected InvalidInput for '{bad}'"
        );
    }

    let s3_root = "s3://bucket-a/wh";
    assert_eq!(
        normalize_object_key(s3_root, "s3://bucket-a/wh/t/data/1.parquet").unwrap(),
        "wh/t/data/1.parquet"
    );
    for bad in [
        "s3://bucket-b/wh/t/data/1.parquet",
        "s3://bucket-a/wh2/t/data/1.parquet",
        "gs://bucket-a/wh/t/data/1.parquet",
        "s3://user@bucket-a/wh/t/data/1.parquet",
        "s3://bucket-a:9000/wh/t/data/1.parquet",
    ] {
        assert!(
            matches!(
                normalize_object_key(s3_root, bad),
                Err(LakeError::InvalidInput(_))
            ),
            "expected InvalidInput for '{bad}'"
        );
    }

    // Non-URL roots must reject ANY scheme:// URI (preventing cross-scheme/cross-bucket escape).
    for non_url_root in ["relative/warehouse", ""] {
        for bad in [
            "s3://evil-bucket/wh/a.parquet",
            "gs://evil-bucket/wh/a.parquet",
            "file:///etc/passwd",
            "https://evil.example/a.parquet",
        ] {
            assert!(
                matches!(
                    normalize_object_key(non_url_root, bad),
                    Err(LakeError::InvalidInput(_))
                ),
                "expected InvalidInput for non-URL root '{non_url_root}' and '{bad}'"
            );
        }
    }

    // Cleartext OAuth2 token_url to a remote host must fail closed.
    let err = IcebergRestCatalog::new(IcebergRestCatalogConfig {
        uri: "https://catalog.example.com".to_string(),
        warehouse: None,
        prefix: None,
        auth: IcebergRestAuth::OAuth2ClientCredentials {
            client_id: "cid".to_string(),
            client_secret: "csec".to_string(),
            scope: None,
            token_url: Some("http://remote-idp.example.com/oauth/token".to_string()),
        },
        storage_options: HashMap::new(),
        headers: HashMap::new(),
        timeout_secs: None,
    })
    .err()
    .expect("remote cleartext http:// token_url must be rejected");
    assert!(matches!(err, LakeError::InvalidInput(_)));
}

#[tokio::test]
async fn file_warehouse_layout_matches_metadata_uris_and_version_hint_probes_forward() {
    let tmp = tempfile::tempdir().unwrap();
    let warehouse_uri = format!("file://{}", tmp.path().display());
    let catalog = IcebergStorageCatalog::open(_lake::iceberg::IcebergStorageCatalogConfig {
        warehouse_uri: warehouse_uri.clone(),
        storage_options: HashMap::new(),
    })
    .unwrap();
    catalog
        .create_namespace(&["analytics".to_string()], HashMap::new())
        .await
        .unwrap();

    let schema = events_schema();
    let table_id = TableIdentifier::parse("analytics.orders").unwrap();
    let table = catalog
        .create_iceberg_table(&table_id, Arc::clone(&schema), None, HashMap::new())
        .await
        .unwrap();
    let _s1 = table
        .append_batches(vec![events_batch(&schema, &[1, 2], "us", &[10, 20])])
        .await
        .unwrap();
    let s2 = table
        .append_batches(vec![events_batch(&schema, &[3, 4], "eu", &[30, 40])])
        .await
        .unwrap();

    // Verify v3.metadata.json exists on disk and EVERY URI inside it resolves to an actual on-disk file.
    let v3_path = tmp
        .path()
        .join("analytics/orders/metadata/v3.metadata.json");
    assert!(v3_path.is_file(), "expected {}", v3_path.display());
    let meta: IcebergTableMetadata =
        serde_json::from_slice(&std::fs::read(&v3_path).unwrap()).unwrap();
    let snap = meta
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == s2.snapshot_id)
        .unwrap();
    let ml_disk = url::Url::parse(&snap.manifest_list)
        .unwrap()
        .to_file_path()
        .unwrap();
    assert!(
        ml_disk.is_file(),
        "manifest list missing at {}",
        ml_disk.display()
    );
    let ml_entries = read_manifest_list(&std::fs::read(&ml_disk).unwrap()).unwrap();
    assert!(!ml_entries.is_empty());
    for ml in &ml_entries {
        let m_disk = url::Url::parse(&ml.manifest_path)
            .unwrap()
            .to_file_path()
            .unwrap();
        assert!(m_disk.is_file(), "manifest missing at {}", m_disk.display());
        let entries = read_manifest(&std::fs::read(&m_disk).unwrap()).unwrap();
        for e in entries {
            let df_disk = url::Url::parse(&e.data_file.file_path)
                .unwrap()
                .to_file_path()
                .unwrap();
            assert!(
                df_disk.is_file(),
                "Parquet data file missing at {}",
                df_disk.display()
            );
        }
    }

    // External engine opening table.location directly must see metadata/ and data/ files.
    let external_store = ObjectStoreEngine::from_url(&meta.location, None).unwrap();
    let ext_objs = external_store.list(None).await.unwrap();
    assert!(ext_objs.iter().any(|o| o.path.starts_with("data/")));
    assert!(
        ext_objs
            .iter()
            .any(|o| o.path == "metadata/v3.metadata.json")
    );

    // Corrupt/lag version-hint.text back to "1" and verify load_table probes forward to v3!
    std::fs::write(
        tmp.path()
            .join("analytics/orders/metadata/version-hint.text"),
        b"1",
    )
    .unwrap();
    let reloaded = catalog.load_table(&table_id).await.unwrap();
    assert_eq!(
        reloaded.current_snapshot().unwrap().snapshot_id,
        s2.snapshot_id
    );
    assert_eq!(
        collect_ids(reloaded, None, None, None).await,
        vec![1, 2, 3, 4]
    );

    // drop_table must remove ALL files (metadata AND data) under analytics/orders.
    catalog.drop_table(&table_id).await.unwrap();
    let remaining = catalog
        .store()
        .list(Some("analytics/orders/"))
        .await
        .unwrap();
    assert!(
        remaining.is_empty(),
        "drop_table left orphan files: {remaining:?}"
    );
}

#[tokio::test]
async fn concurrent_two_writer_acid_commits_and_mixed_partition_splitting() {
    let store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
    let catalog = IcebergStorageCatalog::from_store("memory://wh", Arc::clone(&store));
    let schema = events_schema();
    let part_spec = PartitionSpec {
        spec_id: 0,
        fields: vec![PartitionField {
            source_id: 2,
            field_id: 1000,
            name: "region".to_string(),
            transform: PartitionTransform::Identity,
        }],
    };
    let tid = TableIdentifier::parse("db.concurrent").unwrap();
    let table_shared = catalog
        .create_iceberg_table(&tid, Arc::clone(&schema), Some(part_spec), HashMap::new())
        .await
        .unwrap();

    // 1. Mixed-partition single batch splits into 2 files and produces true min/max manifest summaries.
    let mixed = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec![
                "us-east", "eu-west", "us-east", "eu-west",
            ])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
        ],
    )
    .unwrap();
    let _s1 = table_shared.append_batches(vec![mixed]).await.unwrap();
    let (_, _, files_after_mixed, _) = table_shared.read_snapshot_files(None).await.unwrap();
    assert_eq!(
        files_after_mixed.len(),
        2,
        "mixed partition batch must split into 2 Parquet files"
    );
    assert_eq!(
        collect_ids(
            Arc::clone(&table_shared) as Arc<dyn LakeTable>,
            Some(ScanFilter::Eq {
                column: "region".to_string(),
                value: ScalarValue::String("eu-west".to_string()),
            }),
            None,
            None,
        )
        .await,
        vec![2, 4]
    );

    // 2. Concurrent appends on the SAME Arc<IcebergTable> serialize cleanly with zero lost updates.
    let t1 = Arc::clone(&table_shared);
    let t2 = Arc::clone(&table_shared);
    let b1 = events_batch(&schema, &[10, 11], "ap-south", &[100, 110]);
    let b2 = events_batch(&schema, &[20, 21], "us-west", &[200, 210]);
    let (r1, r2) = tokio::join!(t1.append_batches(vec![b1]), t2.append_batches(vec![b2]));
    r1.unwrap();
    r2.unwrap();
    assert_eq!(
        collect_ids(
            Arc::clone(&table_shared) as Arc<dyn LakeTable>,
            None,
            None,
            None
        )
        .await,
        vec![1, 2, 3, 4, 10, 11, 20, 21]
    );

    // 3. Two independent handles opened at the same version race: exactly 1 succeeds and 1 gets Conflict.
    let h1 = catalog.load_iceberg_table(&tid).await.unwrap();
    let h2 = catalog.load_iceberg_table(&tid).await.unwrap();
    let ba = events_batch(&schema, &[100], "us-east", &[1]);
    let bb = events_batch(&schema, &[200], "eu-west", &[2]);
    let (ra, rb) = tokio::join!(h1.append_batches(vec![ba]), h2.append_batches(vec![bb]));
    match (ra, rb) {
        (Ok(_), Err(LakeError::Conflict(_))) | (Err(LakeError::Conflict(_)), Ok(_)) => {}
        other => panic!("expected exactly one Ok and one Conflict, got {other:?}"),
    }
}
