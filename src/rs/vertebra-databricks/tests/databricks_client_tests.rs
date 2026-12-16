mod common;

use std::io::Cursor;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use _databricks::client::{DatabricksClient, DatabricksClientConfig};
use _databricks::codec::{
    DatabricksCellValue, DatabricksParameter, DatabricksQueryOptions, ProtocolMode,
    ResultDisposition,
};
use _databricks::errors::DatabricksError;
use _databricks::thrift_proto::{BinaryReader, BinaryWriter, TMessageType, TType};
use _databricks::thrift_types::{
    THandleIdentifier, TOperationHandle, TSessionHandle, TSparkParameter, TStatus,
};
use _databricks::token::TokenSource;
use arrow_array::{Int64Array, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};
use vertebra_db::arrow_shm::ShmArrowFrameHeader;

use common::{MockResponse, spawn_loopback};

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

#[tokio::test]
async fn thrift_client_forwards_positional_parameter_on_field_1288_and_returns_rows() {
    let captured_params: Arc<Mutex<Vec<TSparkParameter>>> = Arc::new(Mutex::new(Vec::new()));
    let close_session_calls = Arc::new(AtomicUsize::new(0));
    let captured_bg = Arc::clone(&captured_params);
    let close_bg = Arc::clone(&close_session_calls);

    let (addr, _log) = spawn_loopback(move |_m, path, _h, body| {
        assert_eq!(path, "/sql/protocolv1/o/10/cluster-1");
        let mut r = BinaryReader::new(&body);
        let (method, _, seq) = r.read_message_begin().expect("thrift call");
        match method.as_str() {
            "OpenSession" => {
                let session = TSessionHandle {
                    session_id: THandleIdentifier {
                        guid: vec![1, 2],
                        secret: vec![3, 4],
                    },
                };
                MockResponse::bytes(
                    200,
                    "application/x-thrift",
                    write_reply("OpenSession", seq, |w| {
                        w.write_field_begin(TType::Struct, 1);
                        write_ok_status(w)?;
                        w.write_field_begin(TType::Struct, 3);
                        session.write(w)?;
                        w.write_field_stop();
                        Ok(())
                    }),
                )
            }
            "ExecuteStatement" => {
                assert_eq!(r.read_field_begin().unwrap(), Some((TType::Struct, 1)));
                while let Some((tt, id)) = r.read_field_begin().unwrap() {
                    if id == 1288 && tt == TType::List {
                        let (_elem, len) = r.read_list_begin().unwrap();
                        let mut list = Vec::with_capacity(len);
                        for _ in 0..len {
                            list.push(TSparkParameter::read(&mut r).unwrap());
                        }
                        *captured_bg.lock().unwrap_or_else(PoisonError::into_inner) = list;
                    } else {
                        r.skip_value(tt, 1).unwrap();
                    }
                }
                let op = TOperationHandle {
                    operation_id: THandleIdentifier {
                        guid: vec![0xaa, 0xbb],
                        secret: vec![0xcc],
                    },
                    operation_type: 0,
                    has_result_set: true,
                    modified_row_count: None,
                };
                MockResponse::bytes(
                    200,
                    "application/x-thrift",
                    write_reply("ExecuteStatement", seq, |w| {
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
                        write_table_schema(w, &[("n", 4)])?;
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
                    }),
                )
            }
            "CloseSession" => {
                close_bg.fetch_add(1, Ordering::SeqCst);
                MockResponse::bytes(
                    200,
                    "application/x-thrift",
                    write_reply("CloseSession", seq, |w| {
                        w.write_field_begin(TType::Struct, 1);
                        write_ok_status(w)?;
                        w.write_field_stop();
                        Ok(())
                    }),
                )
            }
            other => MockResponse::bytes(
                200,
                "application/x-thrift",
                write_reply(other, seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_stop();
                    Ok(())
                }),
            ),
        }
    })
    .await;

    let client = DatabricksClient::new(
        DatabricksClientConfig {
            host: format!("http://{addr}"),
            http_path: "/sql/protocolv1/o/10/cluster-1".into(),
            protocol: ProtocolMode::Auto,
            ..Default::default()
        },
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("thrift client");
    assert_eq!(client.protocol_name(), "thrift");

    let opts = DatabricksQueryOptions {
        parameters: vec![DatabricksParameter {
            name: None,
            value: Some("42".into()),
            param_type: Some("BIGINT".into()),
        }],
        ..Default::default()
    };

    let result = client
        .execute_statement("SELECT ?", &opts)
        .await
        .expect("execute_statement");
    assert_eq!(result.columns, vec!["n"]);
    assert_eq!(result.rows, vec![vec![DatabricksCellValue::Int64(42)]]);
    assert_eq!(result.statement_id.as_deref(), Some("aabb"));

    let params = captured_params
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!(params.len(), 1);
    assert_eq!(params[0].ordinal, Some(1));
    assert_eq!(params[0].name, None);
    assert_eq!(
        params[0]
            .value
            .as_ref()
            .and_then(|v| v.string_value.as_deref()),
        Some("42")
    );

    client.close_async().await.expect("first close");
    client.close_async().await.expect("second close");
    assert_eq!(close_session_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rest_client_rewrites_positional_parameter_and_streams_arrow_shm() {
    let ipc_blob = Arc::new(make_int64_ipc(vec![100, 200, 300]));
    let ipc_storage = Arc::clone(&ipc_blob);

    let (storage_addr, storage_log) = spawn_loopback(move |_m, path, _h, _b| {
        if path == "/chunk/0" {
            return MockResponse::bytes(200, "application/octet-stream", ipc_storage.to_vec());
        }
        MockResponse::bytes(404, "text/plain", "missing")
    })
    .await;

    let chunk_url = format!("http://{storage_addr}/chunk/0");
    let (api_addr, api_log) = spawn_loopback(move |method, path, _h, body| {
        if method == "POST" && path == "/api/2.0/sql/statements" {
            let req: Value = serde_json::from_slice(&body).unwrap_or_default();
            if req["disposition"] == "INLINE" {
                return MockResponse::json(
                    200,
                    json!({
                        "statement_id": "stmt-rest-inline",
                        "status": { "state": "SUCCEEDED" },
                        "manifest": {
                            "format": "JSON_ARRAY",
                            "total_row_count": 1,
                            "schema": {
                                "column_count": 1,
                                "columns": [{ "name": "v", "type_name": "LONG", "position": 0 }]
                            }
                        },
                        "result": {
                            "chunk_index": 0,
                            "data_array": [["7"]]
                        }
                    }),
                );
            }
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-rest-shm",
                    "status": { "state": "SUCCEEDED" },
                    "manifest": {
                        "format": "ARROW_STREAM",
                        "total_row_count": 3,
                        "schema": {
                            "column_count": 1,
                            "columns": [{ "name": "n", "type_name": "LONG", "position": 0 }]
                        }
                    },
                    "result": {
                        "chunk_index": 0,
                        "external_links": [{
                            "external_link": chunk_url,
                            "chunk_index": 0,
                            "row_count": 3
                        }]
                    }
                }),
            );
        }
        MockResponse::json(404, json!({}))
    })
    .await;

    let client = DatabricksClient::new(
        DatabricksClientConfig {
            host: format!("http://{api_addr}"),
            http_path: "/sql/1.0/endpoints/wh-42".into(),
            protocol: ProtocolMode::Auto,
            ..Default::default()
        },
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("rest client");
    assert_eq!(client.protocol_name(), "rest");
    assert_eq!(client.warehouse_id(), Some("wh-42"));

    let inline_opts = DatabricksQueryOptions {
        disposition: Some(ResultDisposition::Inline),
        parameters: vec![DatabricksParameter {
            name: None,
            value: Some("7".into()),
            param_type: Some("BIGINT".into()),
        }],
        ..Default::default()
    };
    let result = client
        .execute_statement("SELECT ?", &inline_opts)
        .await
        .expect("rest execute_statement");
    assert_eq!(result.columns, vec!["v"]);
    assert_eq!(result.rows, vec![vec![DatabricksCellValue::Int64(7)]]);
    assert_eq!(result.statement_id.as_deref(), Some("stmt-rest-inline"));

    let first_req: Value = serde_json::from_slice(&api_log.snapshot()[0].body).unwrap();
    assert_eq!(first_req["statement"], "SELECT :vtb_p0");
    assert_eq!(first_req["parameters"][0]["name"], "vtb_p0");

    let shm_outcome = client
        .execute_arrow_shm("SELECT n FROM t", &DatabricksQueryOptions::default())
        .await
        .expect("rest execute_arrow_shm");
    assert!(shm_outcome.shm_name.starts_with("/vtb-dbx-"));
    assert_eq!(shm_outcome.row_count, 3);
    assert_eq!(shm_outcome.statement_id.as_deref(), Some("stmt-rest-shm"));

    // SAFETY: Test holds exclusive immutable access to the finalized SHM region.
    let slice = unsafe { shm_outcome.region.as_slice() };
    let hdr = ShmArrowFrameHeader::from_slice(&slice[..16]).expect("header");
    assert_eq!(hdr.byte_len as usize, shm_outcome.byte_len);
    let reader = StreamReader::try_new(Cursor::new(&slice[16..16 + shm_outcome.byte_len]), None)
        .expect("arrow reader");
    let mut vals = Vec::new();
    for batch_res in reader {
        let batch = batch_res.expect("batch");
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array");
        for i in 0..col.len() {
            vals.push(col.value(i));
        }
    }
    assert_eq!(vals, vec![100, 200, 300]);
    drop(shm_outcome.region);

    for req in storage_log.snapshot() {
        assert!(!req.headers.contains_key("authorization"));
    }
}
