use std::io::{Cursor, Write as _};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use _databricks::arrow_rows::arrow_streams_to_rows;
use _databricks::codec::{DatabricksCellValue, DatabricksQueryOptions};
use _databricks::errors::DatabricksError;
#[cfg(feature = "pyo3")]
use _databricks::errors::databricks_error_to_py;
use _databricks::thrift_client::{DEFAULT_THRIFT_FETCH_ROWS, ThriftClientConfig, ThriftHttpClient};
use _databricks::thrift_fetch::{ThriftArrowShmOutcome, ThriftExecutionOutcome};
use _databricks::thrift_proto::{BinaryReader, BinaryWriter, TMessageType, TType};
use _databricks::thrift_types::{
    FetchOrientation, THandleIdentifier, TOperationHandle, TSessionHandle, TStatus,
};
use _databricks::token::TokenSource;
use arrow_array::{Int64Array, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use lz4_flex::frame::FrameEncoder;
#[cfg(feature = "pyo3")]
use pyo3::Python;
#[cfg(feature = "pyo3")]
use pyo3::types::PyAnyMethods as _;
use url::Url;
use vertebra_db::arrow_shm::ShmArrowFrameHeader;
#[cfg(feature = "pyo3")]
use vertebra_db::py_errors::resolve_db_exceptions;

use crate::common::{MockResponse, spawn_loopback, spawn_loopback_async};

const CLUSTER_PATH: &str = "/sql/protocolv1/o/99/cluster-fetch";

fn make_config(addr: SocketAddr) -> ThriftClientConfig {
    ThriftClientConfig {
        endpoint_url: Url::parse(&format!("http://{addr}{CLUSTER_PATH}")).expect("endpoint url"),
        default_catalog: None,
        default_schema: None,
        default_query_timeout_ms: None,
        fetch_rows_per_rpc: DEFAULT_THRIFT_FETCH_ROWS,
        ca_pem: None,
        user_agent: "vertebra-databricks-fetch-test/0.1".to_string(),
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
            guid: vec![0x01, 0x02],
            secret: vec![0x03, 0x04],
        },
    }
}

fn sample_op() -> TOperationHandle {
    TOperationHandle {
        operation_id: THandleIdentifier {
            guid: vec![0xde, 0xad, 0xbe, 0xef],
            secret: vec![0x05, 0x06],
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
    let (method, _, seq) = r.read_message_begin().expect("thrift call");
    (method, seq)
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

fn split_schema_and_batch_frame(ipc: &[u8]) -> (Vec<u8>, Vec<u8>) {
    assert!(ipc.len() >= 8 && ipc[..4] == [0xFF, 0xFF, 0xFF, 0xFF]);
    let meta_size = u32::from_le_bytes([ipc[4], ipc[5], ipc[6], ipc[7]]) as usize;
    let padded_meta = (meta_size + 7) & !7;
    let schema_end = 8 + padded_meta;
    let schema_frame = ipc[..schema_end].to_vec();
    let rest = ipc[schema_end..]
        .strip_suffix(&[0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00])
        .unwrap_or(&ipc[schema_end..])
        .to_vec();
    (schema_frame, rest)
}

fn compress_lz4(raw: &[u8]) -> Vec<u8> {
    let mut enc = FrameEncoder::new(Vec::new());
    enc.write_all(raw).expect("lz4 write");
    enc.finish().expect("lz4 finish")
}

fn read_shm_int64s(region: &Arc<vertebra_core::shm::ShmRegion>, byte_len: usize) -> Vec<i64> {
    // SAFETY: Test holds exclusive immutable access to the finalized SHM region.
    let slice = unsafe { region.as_slice() };
    let hdr = ShmArrowFrameHeader::from_slice(&slice[..16]).expect("header");
    assert_eq!(hdr.byte_len as usize, byte_len);
    let reader =
        StreamReader::try_new(Cursor::new(&slice[16..16 + byte_len]), None).expect("reader");
    let mut out = Vec::new();
    for batch_res in reader {
        let batch = batch_res.expect("batch");
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array");
        for i in 0..col.len() {
            out.push(col.value(i));
        }
    }
    out
}

#[tokio::test]
async fn direct_results_first_page_plus_fetch_results_and_columnar_nulls() {
    let fetch_calls = Arc::new(AtomicUsize::new(0));
    let close_calls = Arc::new(AtomicUsize::new(0));
    let fetch_bg = Arc::clone(&fetch_calls);
    let close_bg = Arc::clone(&close_calls);

    let (addr, _log) = spawn_loopback(move |_m, _p, _h, body| {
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
                    w.write_field_begin(TType::Struct, 2);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Struct, 2);
                    write_table_schema(w, &[("id", 4), ("label", 7)])?;
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Bool, 2);
                    w.write_bool(true);
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::List, 3);
                    w.write_list_begin(TType::Struct, 2)?;
                    w.write_field_begin(TType::Struct, 5);
                    w.write_field_begin(TType::List, 1);
                    w.write_list_begin(TType::I64, 2)?;
                    w.write_i64(1);
                    w.write_i64(2);
                    w.write_field_begin(TType::String, 2);
                    w.write_bytes(&[0])?;
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 7);
                    w.write_field_begin(TType::List, 1);
                    w.write_list_begin(TType::String, 2)?;
                    w.write_string("one")?;
                    w.write_string("")?;
                    w.write_field_begin(TType::String, 2);
                    w.write_bytes(&[0b0000_0010])?;
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "FetchResults" => {
                fetch_bg.fetch_add(1, Ordering::SeqCst);
                thrift_ok(write_reply("FetchResults", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Bool, 2);
                    w.write_bool(false);
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::List, 3);
                    w.write_list_begin(TType::Struct, 2)?;
                    w.write_field_begin(TType::Struct, 5);
                    w.write_field_begin(TType::List, 1);
                    w.write_list_begin(TType::I64, 1)?;
                    w.write_i64(0);
                    w.write_field_begin(TType::String, 2);
                    w.write_bytes(&[0b0000_0001])?;
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 7);
                    w.write_field_begin(TType::List, 1);
                    w.write_list_begin(TType::String, 1)?;
                    w.write_string("three")?;
                    w.write_field_begin(TType::String, 2);
                    w.write_bytes(&[0])?;
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "CloseOperation" => {
                close_bg.fetch_add(1, Ordering::SeqCst);
                thrift_ok(write_status_only_reply("CloseOperation", seq))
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

    let outcome = client
        .execute_raw(
            "SELECT id, label FROM t",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("execute_raw");
    let ThriftExecutionOutcome::Rows {
        schema,
        rows,
        operation_id,
    } = outcome
    else {
        panic!("expected Rows");
    };
    assert_eq!(operation_id, "deadbeef");
    assert_eq!(schema.len(), 2);
    assert_eq!(
        rows,
        vec![
            vec![
                DatabricksCellValue::Int64(1),
                DatabricksCellValue::String("one".into())
            ],
            vec![DatabricksCellValue::Int64(2), DatabricksCellValue::Null],
            vec![
                DatabricksCellValue::Null,
                DatabricksCellValue::String("three".into())
            ],
        ]
    );
    assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(close_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn lz4_arrow_batches_decode_to_ipc_streams_and_shm() {
    let (schema_frame, batch1_raw) = split_schema_and_batch_frame(&make_int64_ipc(vec![10, 20]));
    let (_, batch2_raw) = split_schema_and_batch_frame(&make_int64_ipc(vec![30, 40]));
    let schema_arc = Arc::new(schema_frame);
    let b1_lz4 = Arc::new(compress_lz4(&batch1_raw));
    let b2_lz4 = Arc::new(compress_lz4(&batch2_raw));

    let s_bg = Arc::clone(&schema_arc);
    let b1_bg = Arc::clone(&b1_lz4);
    let b2_bg = Arc::clone(&b2_lz4);

    let (addr, _log) = spawn_loopback(move |_m, _p, _h, body| {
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
                    w.write_field_begin(TType::Struct, 2);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Struct, 2);
                    write_table_schema(w, &[("n", 4)])?;
                    w.write_field_begin(TType::Bool, 1282);
                    w.write_bool(true);
                    w.write_field_begin(TType::String, 1283);
                    w.write_bytes(&s_bg)?;
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Bool, 2);
                    w.write_bool(true);
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::List, 1281);
                    w.write_list_begin(TType::Struct, 1)?;
                    w.write_field_begin(TType::String, 1);
                    w.write_bytes(&b1_bg)?;
                    w.write_field_begin(TType::I64, 2);
                    w.write_i64(2);
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "FetchResults" => thrift_ok(write_reply("FetchResults", seq, |w| {
                w.write_field_begin(TType::Struct, 1);
                write_ok_status(w)?;
                w.write_field_begin(TType::Bool, 2);
                w.write_bool(false);
                w.write_field_begin(TType::Struct, 3);
                w.write_field_begin(TType::List, 1281);
                w.write_list_begin(TType::Struct, 1)?;
                w.write_field_begin(TType::String, 1);
                w.write_bytes(&b2_bg)?;
                w.write_field_begin(TType::I64, 2);
                w.write_i64(2);
                w.write_field_stop();
                w.write_field_stop();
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

    let raw = client
        .execute_raw(
            "SELECT n FROM t",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("execute_raw");
    let ThriftExecutionOutcome::ArrowStreams { streams, .. } = raw else {
        panic!("expected ArrowStreams");
    };
    let (_cols, rows) = arrow_streams_to_rows(&streams).expect("decode streams");
    assert_eq!(
        rows,
        vec![
            vec![DatabricksCellValue::Int64(10)],
            vec![DatabricksCellValue::Int64(20)],
            vec![DatabricksCellValue::Int64(30)],
            vec![DatabricksCellValue::Int64(40)],
        ]
    );

    let shm = client
        .execute_arrow_shm_raw(
            "SELECT n FROM t",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("execute_arrow_shm_raw");
    let ThriftArrowShmOutcome::Shm {
        shm_name,
        byte_len,
        row_count,
        region,
        ..
    } = shm
    else {
        panic!("expected Shm");
    };
    assert!(shm_name.starts_with("/vtb-dbx-"));
    assert_eq!(row_count, 4);
    assert_eq!(read_shm_int64s(&region, byte_len), vec![10, 20, 30, 40]);
    drop(region);
}

#[tokio::test]
async fn cloud_fetch_result_links_prefetch_concurrently_without_authorization_into_shm() {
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

    let (storage_addr, storage_log) = spawn_loopback_async(move |_m, path, _h, _b| {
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
                "/cf/0" => &b0,
                "/cf/1" => &b1,
                "/cf/2" => &b2,
                "/cf/3" => &b3,
                _ => return MockResponse::bytes(404, "text/plain", "missing"),
            };
            MockResponse::bytes(200, "application/octet-stream", data.to_vec())
        }
    })
    .await;

    let storage_base = format!("http://{storage_addr}");
    let storage_base_bg = storage_base.clone();
    let (api_addr, _api_log) = spawn_loopback(move |_m, _p, _h, body| {
        let (method, seq) = read_method_and_seq(&body);
        match method.as_str() {
            "OpenSession" => thrift_ok(write_open_session_reply(seq)),
            "ExecuteStatement" => {
                let op = sample_op();
                let u0 = format!("{storage_base_bg}/cf/0");
                let u1 = format!("{storage_base_bg}/cf/1");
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
                    write_table_schema(w, &[("n", 4)])?;
                    w.write_field_begin(TType::Bool, 1282);
                    w.write_bool(true);
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Bool, 2);
                    w.write_bool(true);
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::List, 1282);
                    w.write_list_begin(TType::Struct, 2)?;
                    for (offset, url) in [(0i64, u0), (2i64, u1)] {
                        w.write_field_begin(TType::String, 1);
                        w.write_string(&url)?;
                        w.write_field_begin(TType::I64, 2);
                        w.write_i64(1_800_000_000);
                        w.write_field_begin(TType::I64, 3);
                        w.write_i64(offset);
                        w.write_field_begin(TType::I64, 4);
                        w.write_i64(2);
                        w.write_field_begin(TType::I64, 5);
                        w.write_i64(128);
                        w.write_field_begin(TType::Map, 6);
                        w.write_map_begin(TType::String, TType::String, 2)?;
                        w.write_string("Authorization")?;
                        w.write_string("Bearer should-be-stripped")?;
                        w.write_string("x-ms-version")?;
                        w.write_string("2020-04-08")?;
                        w.write_field_stop();
                    }
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "FetchResults" => {
                let u2 = format!("{storage_base_bg}/cf/2");
                let u3 = format!("{storage_base_bg}/cf/3");
                thrift_ok(write_reply("FetchResults", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Bool, 2);
                    w.write_bool(false);
                    w.write_field_begin(TType::Struct, 3);
                    w.write_field_begin(TType::List, 1282);
                    w.write_list_begin(TType::Struct, 2)?;
                    for (offset, url) in [(4i64, u2), (6i64, u3)] {
                        w.write_field_begin(TType::String, 1);
                        w.write_string(&url)?;
                        w.write_field_begin(TType::I64, 2);
                        w.write_i64(1_800_000_000);
                        w.write_field_begin(TType::I64, 3);
                        w.write_i64(offset);
                        w.write_field_begin(TType::I64, 4);
                        w.write_i64(2);
                        w.write_field_begin(TType::I64, 5);
                        w.write_i64(128);
                        w.write_field_stop();
                    }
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
        make_config(api_addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let shm = client
        .execute_arrow_shm_raw(
            "SELECT n FROM cf",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("cloud fetch shm");
    let ThriftArrowShmOutcome::Shm {
        byte_len,
        row_count,
        region,
        ..
    } = shm
    else {
        panic!("expected Shm");
    };
    assert_eq!(row_count, 8);
    assert_eq!(
        read_shm_int64s(&region, byte_len),
        vec![1, 2, 3, 4, 5, 6, 7, 8]
    );
    drop(region);

    assert!(
        max_in_flight.load(Ordering::SeqCst) >= 2,
        "expected concurrent Cloud Fetch prefetch across links"
    );
    let storage_reqs = storage_log.snapshot();
    assert_eq!(storage_reqs.len(), 4);
    for req in &storage_reqs {
        assert!(
            !req.headers.contains_key("authorization"),
            "storage request leaked Authorization header: {:?}",
            req.headers
        );
    }
}

#[tokio::test]
async fn zero_row_result_preserves_column_schema_and_fetch_error_closes_operation() {
    let methods: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let methods_bg = Arc::clone(&methods);
    let fail_fetch = Arc::new(AtomicUsize::new(0));
    let fail_bg = Arc::clone(&fail_fetch);

    let (addr, _log) = spawn_loopback(move |_m, _p, _h, body| {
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
                write_ok_status(w)?;
                w.write_field_begin(TType::I32, 2);
                w.write_i32(2);
                w.write_field_stop();
                Ok(())
            })),
            "GetResultSetMetadata" => thrift_ok(write_reply("GetResultSetMetadata", seq, |w| {
                w.write_field_begin(TType::Struct, 1);
                write_ok_status(w)?;
                w.write_field_begin(TType::Struct, 2);
                write_table_schema(w, &[("id", 4), ("name", 7)])?;
                w.write_field_stop();
                Ok(())
            })),
            "FetchResults" => {
                if fail_bg.load(Ordering::SeqCst) == 1 {
                    return thrift_ok(write_reply("FetchResults", seq, |w| {
                        w.write_field_begin(TType::Struct, 1);
                        TStatus {
                            status_code: 3,
                            sql_state: Some("HY000".into()),
                            error_code: Some(500),
                            error_message: Some("fetch failed".into()),
                            ..Default::default()
                        }
                        .write(w)?;
                        w.write_field_stop();
                        Ok(())
                    }));
                }
                thrift_ok(write_reply("FetchResults", seq, |w| {
                    w.write_field_begin(TType::Struct, 1);
                    write_ok_status(w)?;
                    w.write_field_begin(TType::Bool, 2);
                    w.write_bool(false);
                    w.write_field_begin(TType::Struct, 3);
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

    let empty_raw = client
        .execute_raw(
            "SELECT id, name WHERE false",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("zero-row query");
    let ThriftExecutionOutcome::Rows { schema, rows, .. } = empty_raw else {
        panic!("expected empty Rows");
    };
    assert_eq!(schema.len(), 2);
    assert_eq!(schema[0].name, "id");
    assert_eq!(schema[1].name, "name");
    assert!(rows.is_empty());

    let empty_shm = client
        .execute_arrow_shm_raw(
            "SELECT id, name WHERE false",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("zero-row shm");
    let ThriftArrowShmOutcome::Shm {
        schema: shm_schema,
        byte_len,
        row_count,
        region,
        ..
    } = empty_shm
    else {
        panic!("expected zero-row Shm");
    };
    assert_eq!(row_count, 0);
    assert_eq!(shm_schema.len(), 2);
    // SAFETY: Test holds exclusive immutable access to the finalized SHM region.
    let slice = unsafe { region.as_slice() };
    let reader = StreamReader::try_new(Cursor::new(&slice[16..16 + byte_len]), None)
        .expect("zero-row arrow schema reader");
    assert_eq!(reader.schema().fields().len(), 2);
    assert_eq!(reader.schema().field(0).name(), "id");
    assert_eq!(reader.schema().field(1).name(), "name");
    drop(region);

    methods
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    fail_fetch.store(1, Ordering::SeqCst);
    let err = client
        .execute_raw("SELECT fail", &DatabricksQueryOptions::default(), &active)
        .await
        .expect_err("fetch error must fail");
    assert!(matches!(err, DatabricksError::Thrift { .. }));
    let recorded = methods
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert!(recorded.contains(&"CloseOperation".to_string()));
}

fn read_fetch_orientation(body: &[u8]) -> i32 {
    let mut r = BinaryReader::new(body);
    let (_method, _, _seq) = r.read_message_begin().expect("thrift call");
    let mut orientation = FetchOrientation::Next as i32;
    while let Some((tt, id)) = r.read_field_begin().expect("outer field") {
        if id == 1 && tt == TType::Struct {
            while let Some((inner_tt, inner_id)) = r.read_field_begin().expect("req field") {
                if inner_id == 2 && inner_tt == TType::I32 {
                    orientation = r.read_i32().expect("orientation");
                } else {
                    r.skip_value(inner_tt, 2).expect("skip req field");
                }
            }
        } else {
            r.skip_value(tt, 1).expect("skip outer field");
        }
    }
    orientation
}

fn write_result_links_page(
    w: &mut BinaryWriter,
    has_more_rows: bool,
    links: &[(i64, i64, &str)],
) -> Result<(), DatabricksError> {
    w.write_field_begin(TType::Struct, 1);
    write_ok_status(w)?;
    w.write_field_begin(TType::Bool, 2);
    w.write_bool(has_more_rows);
    w.write_field_begin(TType::Struct, 3);
    w.write_field_begin(TType::List, 1282);
    w.write_list_begin(TType::Struct, links.len())?;
    for (offset, row_count, url) in links {
        w.write_field_begin(TType::String, 1);
        w.write_string(url)?;
        w.write_field_begin(TType::I64, 2);
        w.write_i64(1_800_000_000);
        w.write_field_begin(TType::I64, 3);
        w.write_i64(*offset);
        w.write_field_begin(TType::I64, 4);
        w.write_i64(*row_count);
        w.write_field_begin(TType::I64, 5);
        w.write_i64(128);
        w.write_field_stop();
    }
    w.write_field_stop();
    w.write_field_stop();
    Ok(())
}

#[tokio::test]
async fn expired_cloud_fetch_link_refreshes_once_via_fetch_results_for_all_and_shm() {
    let blob0 = Arc::new(compress_lz4(&make_int64_ipc(vec![10, 20])));
    let blob1 = Arc::new(compress_lz4(&make_int64_ipc(vec![30, 40])));

    let b0 = Arc::clone(&blob0);
    let b1 = Arc::clone(&blob1);
    let (storage_addr, storage_log) = spawn_loopback(move |_m, path, _h, _b| match path.as_str() {
        "/expired-403" => MockResponse::bytes(403, "text/plain", "Signature expired"),
        "/expired-404" => MockResponse::bytes(404, "text/plain", "Presigned key missing"),
        "/fresh/0" => MockResponse::bytes(200, "application/octet-stream", b0.to_vec()),
        "/fresh/1" => MockResponse::bytes(200, "application/octet-stream", b1.to_vec()),
        _ => MockResponse::bytes(404, "text/plain", "missing"),
    })
    .await;

    let storage_base = format!("http://{storage_addr}");
    let storage_bg = storage_base.clone();
    let orientations = Arc::new(Mutex::new(Vec::<i32>::new()));
    let orientations_bg = Arc::clone(&orientations);
    let page_cursor = Arc::new(AtomicUsize::new(1));
    let page_cursor_bg = Arc::clone(&page_cursor);

    let (api_addr, _api_log) = spawn_loopback(move |_m, _p, _h, body| {
        let (method, seq) = read_method_and_seq(&body);
        match method.as_str() {
            "OpenSession" => thrift_ok(write_open_session_reply(seq)),
            "ExecuteStatement" => {
                page_cursor_bg.store(1, Ordering::SeqCst);
                let op = sample_op();
                let u0_expired = format!("{storage_bg}/expired-403");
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
                    write_table_schema(w, &[("n", 4)])?;
                    w.write_field_begin(TType::Bool, 1282);
                    w.write_bool(true);
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 3);
                    write_result_links_page(w, true, &[(0, 2, &u0_expired)])?;
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "FetchResults" => {
                let orientation = read_fetch_orientation(&body);
                orientations_bg
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(orientation);

                let page_idx = if orientation == FetchOrientation::First as i32 {
                    page_cursor_bg.store(1, Ordering::SeqCst);
                    0
                } else {
                    page_cursor_bg.fetch_add(1, Ordering::SeqCst)
                };

                if page_idx == 0 {
                    let u0_fresh = format!("{storage_bg}/fresh/0");
                    thrift_ok(write_reply("FetchResults", seq, |w| {
                        write_result_links_page(w, true, &[(0, 2, &u0_fresh)])
                    }))
                } else {
                    let u1 = if page_cursor_bg.load(Ordering::SeqCst) > 1
                        && orientation == FetchOrientation::Next as i32
                    {
                        if orientations_bg
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .contains(&(FetchOrientation::First as i32))
                        {
                            format!("{storage_bg}/fresh/1")
                        } else {
                            format!("{storage_bg}/expired-404")
                        }
                    } else {
                        format!("{storage_bg}/expired-404")
                    };
                    thrift_ok(write_reply("FetchResults", seq, |w| {
                        write_result_links_page(w, false, &[(2, 2, &u1)])
                    }))
                }
            }
            other => thrift_ok(write_status_only_reply(other, seq)),
        }
    })
    .await;

    let client = ThriftHttpClient::new(
        make_config(api_addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let raw = client
        .execute_raw(
            "SELECT n FROM cf_refresh",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("fetch_all refresh succeeds");
    let ThriftExecutionOutcome::ArrowStreams { streams, .. } = raw else {
        panic!("expected ArrowStreams");
    };
    let (_cols, rows) = arrow_streams_to_rows(&streams).expect("decode streams");
    assert_eq!(
        rows,
        vec![
            vec![DatabricksCellValue::Int64(10)],
            vec![DatabricksCellValue::Int64(20)],
            vec![DatabricksCellValue::Int64(30)],
            vec![DatabricksCellValue::Int64(40)],
        ]
    );
    let recorded_orientations = orientations
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert!(recorded_orientations.contains(&(FetchOrientation::First as i32)));

    orientations
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    let shm = client
        .execute_arrow_shm_raw(
            "SELECT n FROM cf_refresh",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect("fetch_all_to_shm refresh succeeds");
    let ThriftArrowShmOutcome::Shm {
        byte_len,
        row_count,
        region,
        ..
    } = shm
    else {
        panic!("expected Shm");
    };
    assert_eq!(row_count, 4);
    assert_eq!(read_shm_int64s(&region, byte_len), vec![10, 20, 30, 40]);
    drop(region);

    let shm_orientations = orientations
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert!(shm_orientations.contains(&(FetchOrientation::First as i32)));
    assert!(
        storage_log
            .snapshot()
            .iter()
            .any(|req| req.path == "/expired-403")
    );
    assert!(
        storage_log
            .snapshot()
            .iter()
            .any(|req| req.path == "/expired-404")
    );
}

#[tokio::test]
async fn doubly_expired_cloud_fetch_link_fails_with_presigned_link_expired_without_loop() {
    let storage_hits = Arc::new(AtomicUsize::new(0));
    let storage_hits_bg = Arc::clone(&storage_hits);
    let (storage_addr, _storage_log) = spawn_loopback(move |_m, _p, _h, _b| {
        storage_hits_bg.fetch_add(1, Ordering::SeqCst);
        MockResponse::bytes(403, "text/plain", "Still expired")
    })
    .await;

    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let refresh_calls_bg = Arc::clone(&refresh_calls);
    let storage_base = format!("http://{storage_addr}");
    let (api_addr, _api_log) = spawn_loopback(move |_m, _p, _h, body| {
        let (method, seq) = read_method_and_seq(&body);
        match method.as_str() {
            "OpenSession" => thrift_ok(write_open_session_reply(seq)),
            "ExecuteStatement" => {
                let op = sample_op();
                let u_bad = format!("{storage_base}/always-expired-0");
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
                    write_table_schema(w, &[("n", 4)])?;
                    w.write_field_begin(TType::Bool, 1282);
                    w.write_bool(true);
                    w.write_field_stop();
                    w.write_field_begin(TType::Struct, 3);
                    write_result_links_page(w, false, &[(0, 2, &u_bad)])?;
                    w.write_field_stop();
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "FetchResults" => {
                refresh_calls_bg.fetch_add(1, Ordering::SeqCst);
                let u_still_bad = format!("{storage_base}/always-expired-1");
                thrift_ok(write_reply("FetchResults", seq, |w| {
                    write_result_links_page(w, false, &[(0, 2, &u_still_bad)])
                }))
            }
            other => thrift_ok(write_status_only_reply(other, seq)),
        }
    })
    .await;

    let client = ThriftHttpClient::new(
        make_config(api_addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let err = client
        .execute_raw(
            "SELECT n FROM cf_doubly_expired",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
        .expect_err("doubly expired link must fail");
    match err {
        DatabricksError::Api {
            status,
            ref error_code,
            ..
        } => {
            assert_eq!(status, 403);
            assert_eq!(error_code.as_deref(), Some("PRESIGNED_LINK_EXPIRED"));
        }
        other => panic!("expected PRESIGNED_LINK_EXPIRED Api error, got {other:?}"),
    }
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(storage_hits.load(Ordering::SeqCst), 2);

    let Err(shm_err) = client
        .execute_arrow_shm_raw(
            "SELECT n FROM cf_doubly_expired",
            &DatabricksQueryOptions::default(),
            &active,
        )
        .await
    else {
        panic!("doubly expired shm link must fail");
    };
    assert!(matches!(
        shm_err,
        DatabricksError::Api {
            status: 403,
            error_code: Some(ref code),
            ..
        } if code == "PRESIGNED_LINK_EXPIRED"
    ));
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 2);
    assert_eq!(storage_hits.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn thrift_network_and_operation_timeouts_map_to_transient_python_exceptions() {
    let (addr, _log) = spawn_loopback_async(move |_m, _p, _h, body| async move {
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
                    w.write_field_stop();
                    Ok(())
                }))
            }
            "GetOperationStatus" => thrift_ok(write_reply("GetOperationStatus", seq, |w| {
                w.write_field_begin(TType::Struct, 1);
                write_ok_status(w)?;
                w.write_field_begin(TType::I32, 2);
                w.write_i32(8);
                w.write_field_begin(TType::String, 5);
                w.write_string("warehouse timed out")?;
                w.write_field_stop();
                Ok(())
            })),
            "SlowRpc" => {
                tokio::time::sleep(Duration::from_millis(120)).await;
                thrift_ok(write_status_only_reply("SlowRpc", seq))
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

    let op_timeout_err = client
        .run_statement("SELECT 1", &DatabricksQueryOptions::default(), &active)
        .await
        .expect_err("TOperationState::TimedOut must fail");
    assert!(matches!(op_timeout_err, DatabricksError::Timeout(_)));

    let mut slow_req = BinaryWriter::new();
    slow_req
        .write_message_begin("SlowRpc", TMessageType::Call, 99)
        .expect("slow header");
    slow_req.write_field_stop();
    let reqwest_timeout_err = client
        .call_with_timeout(slow_req.into_bytes(), Some(Duration::from_millis(25)))
        .await
        .expect_err("reqwest timeout must fail");
    assert!(
        matches!(reqwest_timeout_err, DatabricksError::Timeout(_)),
        "expected Timeout, got {reqwest_timeout_err:?}"
    );

    #[cfg(feature = "pyo3")]
    {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("exception types");
            for err in [
                op_timeout_err,
                reqwest_timeout_err,
                DatabricksError::Thrift {
                    message: "sqlstate timeout".into(),
                    sqlstate: Some("HYT00".into()),
                    error_code: None,
                },
                DatabricksError::Thrift {
                    message: "sqlstate timeout 57014".into(),
                    sqlstate: Some("57014".into()),
                    error_code: None,
                },
            ] {
                let py_err = databricks_error_to_py(py, err);
                assert!(py_err.is_instance(py, types.operational.bind(py)));
                let is_transient = py_err
                    .value(py)
                    .getattr("is_transient")
                    .expect("is_transient")
                    .extract::<bool>()
                    .expect("bool");
                assert!(is_transient, "expected is_transient=True for {py_err:?}");
            }
        });
    }
}
