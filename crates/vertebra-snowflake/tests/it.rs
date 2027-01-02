//! Mock HTTP + Arrow IPC integration tests for `vertebra-snowflake`.

use std::collections::HashMap;
use std::convert::Infallible;
use std::io::{Cursor, Write as _};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use _snowflake::arrow_ipc::{
    ChunkCompression, DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES, decompress_arrow_chunk,
};
use _snowflake::client::SnowflakeClient;
use _snowflake::codec::SnowflakeQueryOptions;
use _snowflake::config::{SnowflakeAuthConfig, SnowflakeClientConfig, derive_base_url};
use _snowflake::download::{DownloadError, PresignedDownloader, validate_redirect_target};
use _snowflake::errors::SnowflakeError;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der};
use aws_lc_rs::rsa::{KeyPair as RsaKeyPair, KeySize};
use aws_lc_rs::signature::KeyPair as _;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use bytes::Bytes;
use flate2::Compression;
use flate2::write::GzEncoder;
use http_body_util::{BodyExt as _, Full};
use hyper::body::Incoming;
use hyper::header::{AUTHORIZATION, LOCATION};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use pkcs8::der::pem::PemLabel as _;
use pkcs8::{LineEnding, PrivateKeyInfoRef, SecretDocument};
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use url::Url;
use vertebra_core::TlsProfile;
use vertebra_db::{
    ArrowIpcDelivery, ArrowStreamSource as _, ArrowStreamSourceExt as _, CancelSignal,
    ShmArrowFrameHeader,
};

#[derive(Deserialize)]
struct JwtClaims {
    iss: String,
    sub: String,
}

async fn spawn_mock_server<F, Fut>(handler: F) -> (SocketAddr, tokio::task::JoinHandle<()>)
where
    F: Fn(Request<Incoming>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Response<Full<Bytes>>> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handler = Arc::new(handler);
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let io = TokioIo::new(stream);
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let svc = service_fn(move |req| {
                    let h = Arc::clone(&h);
                    async move { Ok::<_, Infallible>(h(req).await) }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });
    (addr, task)
}

fn make_batch(ids: &[i64], names: &[Option<&str>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ],
    )
    .expect("record batch")
}

fn encode_batch_ipc(batch: &RecordBatch) -> Vec<u8> {
    let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).expect("writer");
    writer.write(batch).expect("write");
    writer.finish().expect("finish");
    writer.into_inner().expect("inner")
}

fn compress_gzip(raw: &[u8]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    enc.write_all(raw).expect("gzip write");
    enc.finish().expect("gzip finish")
}

fn compress_zstd(raw: &[u8]) -> Vec<u8> {
    zstd::stream::encode_all(raw, 1).expect("zstd encode")
}

fn generate_rsa_pem() -> (RsaKeyPair, Vec<u8>) {
    let kp = RsaKeyPair::generate(KeySize::Rsa2048).expect("generate rsa");
    let der: Pkcs8V1Der<'static> = kp.as_der().expect("pkcs8 der");
    let doc = SecretDocument::try_from(der.as_ref()).expect("secret doc");
    let pem = doc
        .to_pem(PrivateKeyInfoRef::PEM_LABEL, LineEnding::LF)
        .expect("pem")
        .to_string();
    (kp, pem.into_bytes())
}

#[tokio::test]
async fn keypair_jwt_async_poll_and_multi_partition_arrow_stream() {
    let (kp, pem) = generate_rsa_pem();
    let pub_der = Arc::new(kp.public_key().as_ref().to_vec());

    let p0_ipc = encode_batch_ipc(&make_batch(&[1, 2], &[Some("a"), None]));
    let p1_gz = Arc::new(compress_gzip(&encode_batch_ipc(&make_batch(
        &[3, 4],
        &[Some("c"), Some("d")],
    ))));
    let p2_zst = Arc::new(compress_zstd(&encode_batch_ipc(&make_batch(
        &[5],
        &[Some("e")],
    ))));
    let p0_b64 = Arc::new(BASE64_STD.encode(&p0_ipc));

    let p1_gz_srv = Arc::clone(&p1_gz);
    let p2_zst_srv = Arc::clone(&p2_zst);
    let p2_done = Arc::new(Notify::new());
    let p2_done_srv = Arc::clone(&p2_done);
    let (storage_addr, storage_srv) = spawn_mock_server(move |req: Request<Incoming>| {
        let p1 = Arc::clone(&p1_gz_srv);
        let p2 = Arc::clone(&p2_zst_srv);
        let p2_done = Arc::clone(&p2_done_srv);
        async move {
            assert!(
                req.headers().get(AUTHORIZATION).is_none(),
                "storage must never receive Authorization"
            );
            match req.uri().path() {
                "/chunk/1" => {
                    p2_done.notified().await;
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from((*p1).clone())))
                        .unwrap()
                }
                "/chunk/2" => {
                    p2_done.notify_one();
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from((*p2).clone())))
                        .unwrap()
                }
                _ => Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            }
        }
    })
    .await;

    let poll_count = Arc::new(AtomicUsize::new(0));
    let poll_c = Arc::clone(&poll_count);
    let p0_srv = Arc::clone(&p0_b64);
    let pub_srv = Arc::clone(&pub_der);

    let (api_addr, api_srv) = spawn_mock_server(move |req: Request<Incoming>| {
        let poll_c = Arc::clone(&poll_c);
        let p0 = Arc::clone(&p0_srv);
        let pub_der = Arc::clone(&pub_srv);
        async move {
            let auth = req
                .headers()
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let jwt = auth.strip_prefix("Bearer ").expect("Bearer JWT");
            let dk = DecodingKey::from_rsa_der(&pub_der);
            let mut val = Validation::new(Algorithm::RS256);
            val.validate_aud = false;
            let claims = decode::<JwtClaims>(jwt, &dk, &val)
                .expect("valid RS256 JWT")
                .claims;
            assert_eq!(claims.sub, "MYORG-MYACCT.ALICE");
            assert!(claims.iss.starts_with("MYORG-MYACCT.ALICE.SHA256:"));
            assert_eq!(
                req.headers()
                    .get("x-snowflake-authorization-token-type")
                    .and_then(|v| v.to_str().ok()),
                Some("KEYPAIR_JWT")
            );

            match req.uri().path() {
                "/api/v2/statements" => Response::builder()
                    .status(StatusCode::ACCEPTED)
                    .body(Full::new(Bytes::from(
                        r#"{"code":"333334","statementHandle":"handle-mp","statementStatusUrl":"/api/v2/statements/handle-mp"}"#,
                    )))
                    .unwrap(),
                "/api/v2/statements/handle-mp" => {
                    let n = poll_c.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        return Response::builder()
                            .status(StatusCode::ACCEPTED)
                            .body(Full::new(Bytes::from(
                                r#"{"code":"333334","statementHandle":"handle-mp"}"#,
                            )))
                            .unwrap();
                    }
                    let body = serde_json::json!({
                        "code": "090001",
                        "statementHandle": "handle-mp",
                        "resultSetMetaData": {
                            "numRows": 5,
                            "format": "arrow",
                            "rowType": [
                                {"name": "id", "type": "fixed", "scale": 0, "precision": 18, "nullable": false},
                                {"name": "name", "type": "text", "nullable": true}
                            ]
                        },
                        "rowsetBase64": *p0,
                        "chunks": [
                            {"url": format!("http://{storage_addr}/chunk/1"), "compression": "gzip"},
                            {"url": format!("http://{storage_addr}/chunk/2"), "compression": "zstd"}
                        ]
                    });
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from(body.to_string())))
                        .unwrap()
                }
                _ => Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            }
        }
    })
    .await;

    let base_url = derive_base_url("myorg-myacct", Some(&format!("http://{api_addr}"))).unwrap();
    let cfg = SnowflakeClientConfig::new(
        "myorg-myacct",
        base_url,
        SnowflakeAuthConfig::KeyPairJwt {
            private_key_pem: pem,
            passphrase: None,
            user: "alice".to_string(),
        },
    )
    .unwrap();
    let client = SnowflakeClient::new(cfg).unwrap();

    let mut stream = client
        .query_arrow_stream("SELECT id, name FROM t", &SnowflakeQueryOptions::default())
        .await
        .expect("arrow stream");
    assert_eq!(stream.schema().fields().len(), 2);

    let mut ids = Vec::new();
    while let Some(batch_res) = stream.next_batch().await {
        let batch = batch_res.expect("batch");
        let id_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..id_col.len() {
            ids.push(id_col.value(i));
        }
    }
    assert_eq!(ids, vec![1, 2, 3, 4, 5]);

    api_srv.abort();
    storage_srv.abort();
}

#[tokio::test]
async fn presigned_downloader_strips_authorization_across_redirects() {
    let saw_custom_hdr = Arc::new(AtomicBool::new(false));
    let saw_hdr_c = Arc::clone(&saw_custom_hdr);

    let (target_addr, target_srv) = spawn_mock_server(move |req: Request<Incoming>| {
        let saw_hdr = Arc::clone(&saw_hdr_c);
        async move {
            assert!(req.headers().get(AUTHORIZATION).is_none());
            assert!(
                req.headers()
                    .get("x-snowflake-authorization-token-type")
                    .is_none()
            );
            if req
                .headers()
                .get("x-chunk-meta")
                .and_then(|v| v.to_str().ok())
                == Some("keep-me")
            {
                saw_hdr.store(true, Ordering::SeqCst);
            }
            Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from_static(b"chunk-payload")))
                .unwrap()
        }
    })
    .await;

    let (hop_addr, hop_srv) = spawn_mock_server(move |req: Request<Incoming>| async move {
        assert!(req.headers().get(AUTHORIZATION).is_none());
        Response::builder()
            .status(StatusCode::FOUND)
            .header(LOCATION, format!("http://{target_addr}/final"))
            .body(Full::new(Bytes::new()))
            .unwrap()
    })
    .await;

    let downloader = PresignedDownloader::new(None, "vertebra-test").unwrap();
    let mut headers = HashMap::new();
    headers.insert("Authorization".to_string(), "Bearer leaked".to_string());
    headers.insert(
        "X-Snowflake-Authorization-Token-Type".to_string(),
        "OAUTH".to_string(),
    );
    headers.insert("x-chunk-meta".to_string(), "keep-me".to_string());

    let bytes = downloader
        .download(&format!("http://{hop_addr}/start"), Some(&headers))
        .await
        .expect("download across redirect");
    assert_eq!(bytes.as_ref(), b"chunk-payload");
    assert!(saw_custom_hdr.load(Ordering::SeqCst));

    hop_srv.abort();
    target_srv.abort();
}

#[test]
fn decompress_chunk_enforces_size_limit_and_rejects_corrupt_streams() {
    let raw = vec![b'A'; 4096];
    let gz = compress_gzip(&raw);
    let zst = compress_zstd(&raw);

    assert!(matches!(
        decompress_arrow_chunk(&gz, ChunkCompression::Gzip, 1024),
        Err(SnowflakeError::Codec(_))
    ));
    assert!(matches!(
        decompress_arrow_chunk(&zst, ChunkCompression::Zstd, 1024),
        Err(SnowflakeError::Codec(_))
    ));
    assert!(matches!(
        decompress_arrow_chunk(&gz[..gz.len() / 2], ChunkCompression::Gzip, 8192),
        Err(SnowflakeError::Codec(_))
    ));
    assert!(matches!(
        decompress_arrow_chunk(&zst[..zst.len() / 2], ChunkCompression::Zstd, 8192),
        Err(SnowflakeError::Codec(_))
    ));
    assert_eq!(
        decompress_arrow_chunk(
            &gz,
            ChunkCompression::Gzip,
            DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES
        )
        .unwrap()
        .len(),
        4096
    );
}

#[tokio::test]
async fn select_to_arrow_delivers_inline_below_threshold_and_vtbarrow_shm_above() {
    let b_ipc = encode_batch_ipc(&make_batch(
        &[10, 20, 30],
        &[Some("x"), Some("y"), Some("z")],
    ));
    let b_b64 = Arc::new(BASE64_STD.encode(&b_ipc));
    let b_srv = Arc::clone(&b_b64);

    let (api_addr, api_srv) = spawn_mock_server(move |req: Request<Incoming>| {
        let b64 = Arc::clone(&b_srv);
        async move {
            let body_bytes = http_body_util::BodyExt::collect(req.into_body())
                .await
                .unwrap()
                .to_bytes();
            let req_json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
            let sql = req_json["statement"].as_str().unwrap_or("");
            let resp_body = if sql.contains("EMPTY") {
                serde_json::json!({
                    "code": "090001",
                    "statementHandle": "h-empty",
                    "resultSetMetaData": {
                        "numRows": 0,
                        "format": "arrow",
                        "rowType": [
                            {"name": "id", "type": "fixed", "scale": 0, "precision": 18, "nullable": false},
                            {"name": "label", "type": "text", "nullable": true}
                        ]
                    }
                })
            } else {
                serde_json::json!({
                    "code": "090001",
                    "statementHandle": "h-rows",
                    "resultSetMetaData": {
                        "numRows": 3,
                        "format": "arrow",
                        "rowType": [
                            {"name": "id", "type": "fixed", "scale": 0, "precision": 18, "nullable": false},
                            {"name": "name", "type": "text", "nullable": true}
                        ]
                    },
                    "rowsetBase64": *b64
                })
            };
            Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from(resp_body.to_string())))
                .unwrap()
        }
    })
    .await;

    let base_url = derive_base_url("acct", Some(&format!("http://{api_addr}"))).unwrap();
    let cfg = SnowflakeClientConfig::new(
        "acct",
        base_url,
        SnowflakeAuthConfig::OAuth {
            token: "tok".to_string(),
        },
    )
    .unwrap();
    let client = SnowflakeClient::new(cfg).unwrap();

    // Below threshold -> Inline
    let inline = client
        .select_to_arrow("SELECT 1", &SnowflakeQueryOptions::default(), 10)
        .await
        .expect("inline");
    assert!(matches!(
        inline,
        ArrowIpcDelivery::Inline { row_count: 3, .. }
    ));

    // Above threshold -> Shm (/vtb-sf-*, valid VTBARROW header)
    let shm = client
        .select_to_arrow("SELECT 1", &SnowflakeQueryOptions::default(), 2)
        .await
        .expect("shm");
    match shm {
        ArrowIpcDelivery::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } => {
            assert!(shm_name.starts_with("/vtb-sf-"));
            assert_eq!(row_count, 3);
            // SAFETY: Exclusive immutable read of finalized SHM region.
            let slice = unsafe { region.as_slice() };
            let hdr = ShmArrowFrameHeader::from_slice(&slice[..16]).expect("VTBARROW header");
            assert_eq!(hdr.byte_len as usize, byte_len);
            let reader =
                StreamReader::try_new(Cursor::new(&slice[16..16 + byte_len]), None).unwrap();
            let rows: usize = reader.map(|r| r.unwrap().num_rows()).sum();
            assert_eq!(rows, 3);
        }
        other => panic!("expected Shm delivery, got {other:?}"),
    }

    // Zero-row schema preservation
    let empty = client
        .select_to_arrow("SELECT EMPTY", &SnowflakeQueryOptions::default(), 10)
        .await
        .expect("empty");
    match empty {
        ArrowIpcDelivery::Inline {
            ipc_bytes,
            row_count,
            columns,
        } => {
            assert_eq!(row_count, 0);
            assert_eq!(columns, vec!["id", "label"]);
            let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None).unwrap();
            assert_eq!(reader.schema().fields().len(), 2);
        }
        other => panic!("expected Inline empty delivery, got {other:?}"),
    }

    api_srv.abort();
}

#[tokio::test]
async fn cancel_handle_cancels_in_flight_poll_and_stream() {
    let cancelled_on_server = Arc::new(AtomicBool::new(false));
    let cancelled_srv = Arc::clone(&cancelled_on_server);
    let submitted = Arc::new(Notify::new());
    let submitted_srv = Arc::clone(&submitted);

    let (api_addr, api_srv) = spawn_mock_server(move |req: Request<Incoming>| {
        let cancelled = Arc::clone(&cancelled_srv);
        let submitted = Arc::clone(&submitted_srv);
        async move {
            match req.uri().path() {
                "/api/v2/statements" => Response::builder()
                    .status(StatusCode::ACCEPTED)
                    .body(Full::new(Bytes::from(
                        r#"{"code":"333334","statementHandle":"h-cancel","statementStatusUrl":"/api/v2/statements/h-cancel"}"#,
                    )))
                    .unwrap(),
                "/api/v2/statements/h-cancel" => {
                    submitted.notify_one();
                    Response::builder()
                        .status(StatusCode::ACCEPTED)
                        .body(Full::new(Bytes::from(
                            r#"{"code":"333334","statementHandle":"h-cancel"}"#,
                        )))
                        .unwrap()
                }
                "/api/v2/statements/h-cancel/cancel" => {
                    cancelled.store(true, Ordering::SeqCst);
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from(r#"{"code":"090001"}"#)))
                        .unwrap()
                }
                _ => Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            }
        }
    })
    .await;

    let base_url = derive_base_url("acct", Some(&format!("http://{api_addr}"))).unwrap();
    let cfg = SnowflakeClientConfig::new(
        "acct",
        base_url,
        SnowflakeAuthConfig::OAuth {
            token: "tok".to_string(),
        },
    )
    .unwrap();
    let client = Arc::new(SnowflakeClient::new(cfg).unwrap());
    let signal = Arc::new(CancelSignal::new());
    let sig_trigger = Arc::clone(&signal);
    let cancel_handle = client.active_cancel_handle();

    let trigger_task = tokio::spawn(async move {
        submitted.notified().await;
        sig_trigger.mark_cancelled();
        let _ = cancel_handle.cancel().await;
    });

    let err = client
        .query_arrow_stream_with_cancel(
            "SELECT slow()",
            &SnowflakeQueryOptions::default(),
            Some(signal),
        )
        .await
        .err()
        .expect("cancelled poll must error");
    assert!(matches!(err, SnowflakeError::Cancelled(_)));
    let _ = trigger_task.await;
    assert!(cancelled_on_server.load(Ordering::SeqCst));

    api_srv.abort();
}

#[tokio::test]
async fn password_mfa_login_390112_renew_and_session_logout() {
    let login_calls = Arc::new(AtomicUsize::new(0));
    let renew_calls = Arc::new(AtomicUsize::new(0));
    let stmt_calls = Arc::new(AtomicUsize::new(0));
    let logout_calls = Arc::new(AtomicUsize::new(0));

    let login_c = Arc::clone(&login_calls);
    let renew_c = Arc::clone(&renew_calls);
    let stmt_c = Arc::clone(&stmt_calls);
    let logout_c = Arc::clone(&logout_calls);

    let (api_addr, api_srv) = spawn_mock_server(move |req: Request<Incoming>| {
        let login_c = Arc::clone(&login_c);
        let renew_c = Arc::clone(&renew_c);
        let stmt_c = Arc::clone(&stmt_c);
        let logout_c = Arc::clone(&logout_c);
        async move {
            let path = req.uri().path().to_string();
            let query = req.uri().query().unwrap_or("").to_string();
            let auth = req
                .headers()
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            let body = req.into_body().collect().await.unwrap().to_bytes();

            if path == "/session/v1/login-request" {
                login_c.fetch_add(1, Ordering::SeqCst);
                let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(payload["data"]["LOGIN_NAME"], "alice");
                assert_eq!(payload["data"]["PASSCODE"], "123456");
                return Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(
                        r#"{"success":true,"data":{"token":"sess-1","masterToken":"master-1","validityInSecondsST":3600}}"#,
                    )))
                    .unwrap();
            }

            if path == "/session/token-request" {
                renew_c.fetch_add(1, Ordering::SeqCst);
                assert_eq!(auth, "Snowflake Token=\"master-1\"");
                let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(payload["oldSessionToken"], "sess-1");
                assert_eq!(payload["requestType"], "RENEW");
                return Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(
                        r#"{"success":true,"data":{"sessionToken":"sess-2","masterToken":"master-2","validityInSecondsST":3600}}"#,
                    )))
                    .unwrap();
            }

            if path == "/api/v2/statements" {
                let n = stmt_c.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    assert_eq!(auth, "Snowflake Token=\"sess-1\"");
                    return Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from(
                            r#"{"code":"390112","message":"Authentication token has expired."}"#,
                        )))
                        .unwrap();
                }
                assert_eq!(auth, "Snowflake Token=\"sess-2\"");
                return Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(
                        r#"{"code":"090001","statementHandle":"h-mfa","resultSetMetaData":{"numRows":1,"format":"jsonv2","rowType":[{"name":"V","type":"fixed","scale":0,"precision":18,"nullable":false}]},"data":[["99"]]}"#,
                    )))
                    .unwrap();
            }

            if path == "/session" && query.contains("delete=true") && query.contains("requestId=") {
                assert_eq!(auth, "Snowflake Token=\"sess-2\"");
                logout_c.fetch_add(1, Ordering::SeqCst);
                return Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(r#"{"success":true}"#)))
                    .unwrap();
            }

            Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::new()))
                .unwrap()
        }
    })
    .await;

    let base_url = derive_base_url("acct", Some(&format!("http://{api_addr}"))).unwrap();
    let cfg = SnowflakeClientConfig::new(
        "acct",
        base_url,
        SnowflakeAuthConfig::PasswordMfa {
            user: "alice".into(),
            password: "pw".into(),
            passcode: Some("123456".into()),
            authenticator: Some("username_password_mfa".into()),
        },
    )
    .unwrap();
    let client = SnowflakeClient::new(cfg).unwrap();
    let res = client
        .execute_statement("SELECT 99 AS V", &SnowflakeQueryOptions::default())
        .await
        .expect("password/MFA renew query");
    assert_eq!(res.rows.len(), 1);
    assert_eq!(login_calls.load(Ordering::SeqCst), 1);
    assert_eq!(renew_calls.load(Ordering::SeqCst), 1);
    assert_eq!(stmt_calls.load(Ordering::SeqCst), 2);

    client.close().await.expect("logout");
    assert_eq!(logout_calls.load(Ordering::SeqCst), 1);

    api_srv.abort();
}

#[tokio::test]
async fn presigned_downloader_edge_cases_and_ssec_stripping() {
    let saw_ssec_cross_origin = Arc::new(AtomicBool::new(false));
    let saw_ssec_c = Arc::clone(&saw_ssec_cross_origin);

    let (origin2_addr, origin2_srv) = spawn_mock_server(move |req: Request<Incoming>| {
        let saw_ssec = Arc::clone(&saw_ssec_c);
        async move {
            assert!(req.headers().get("cookie").is_none());
            assert!(req.headers().get("proxy-authorization").is_none());
            if req
                .headers()
                .get("x-amz-server-side-encryption-customer-key")
                .is_some()
                || req.headers().get("x-ms-encryption-key").is_some()
                || req.headers().get("x-goog-encryption-key").is_some()
            {
                saw_ssec.store(true, Ordering::SeqCst);
            }
            Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from_static(b"ok")))
                .unwrap()
        }
    })
    .await;

    let (srv_addr, srv) = spawn_mock_server(move |req: Request<Incoming>| async move {
        match req.uri().path() {
            "/loop" => Response::builder()
                .status(StatusCode::FOUND)
                .header(LOCATION, "/loop")
                .body(Full::new(Bytes::new()))
                .unwrap(),
            "/no-loc" => Response::builder()
                .status(StatusCode::FOUND)
                .body(Full::new(Bytes::new()))
                .unwrap(),
            "/expired-403" => Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(Full::new(Bytes::from_static(b"AccessDenied")))
                .unwrap(),
            "/expired-404" => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::from_static(b"NoSuchKey")))
                .unwrap(),
            "/cross-ssec" => {
                assert_eq!(
                    req.headers()
                        .get("x-amz-server-side-encryption-customer-key")
                        .and_then(|v| v.to_str().ok()),
                    Some("secret-key")
                );
                Response::builder()
                    .status(StatusCode::FOUND)
                    .header(LOCATION, format!("http://{origin2_addr}/final"))
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            }
            _ => Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from_static(b"ok")))
                .unwrap(),
        }
    })
    .await;

    let dl = PresignedDownloader::new(None, "test").unwrap();

    assert!(matches!(
        dl.download(&format!("http://{srv_addr}/loop"), None).await,
        Err(DownloadError::Other(SnowflakeError::Http(_)))
    ));
    assert!(matches!(
        dl.download(&format!("http://{srv_addr}/no-loc"), None)
            .await,
        Err(DownloadError::Other(SnowflakeError::Http(_)))
    ));
    assert!(matches!(
        dl.download(&format!("http://{srv_addr}/expired-403"), None)
            .await,
        Err(DownloadError::Expired { status: 403, .. })
    ));
    assert!(matches!(
        dl.download(&format!("http://{srv_addr}/expired-404"), None)
            .await,
        Err(DownloadError::Expired { status: 404, .. })
    ));

    let https_url = Url::parse("https://storage.example.com/chunk").unwrap();
    assert!(matches!(
        validate_redirect_target(
            &https_url,
            "http://storage.example.com/downgrade",
            TlsProfile::Compatible
        ),
        Err(DownloadError::Other(SnowflakeError::Http(_)))
    ));

    let mut hdrs = HashMap::new();
    hdrs.insert(
        "x-amz-server-side-encryption-customer-key".into(),
        "secret-key".into(),
    );
    hdrs.insert("x-ms-encryption-key".into(), "azure-secret".into());
    hdrs.insert("x-goog-encryption-key".into(), "gcs-secret".into());
    hdrs.insert("Cookie".into(), "sid=abc".into());
    hdrs.insert("Proxy-Authorization".into(), "Basic leaked".into());
    let payload = dl
        .download(&format!("http://{srv_addr}/cross-ssec"), Some(&hdrs))
        .await
        .expect("cross-origin ssec redirect");
    assert_eq!(payload.as_ref(), b"ok");
    assert!(!saw_ssec_cross_origin.load(Ordering::SeqCst));

    srv.abort();
    origin2_srv.abort();
}

#[tokio::test]
async fn query_timeout_cancels_statement_and_returns_timeout() {
    let cancel_seen = Arc::new(AtomicBool::new(false));
    let cancel_srv = Arc::clone(&cancel_seen);

    let (api_addr, api_srv) = spawn_mock_server(move |req: Request<Incoming>| {
        let cancel_srv = Arc::clone(&cancel_srv);
        async move {
            match req.uri().path() {
                "/api/v2/statements" => Response::builder()
                    .status(StatusCode::ACCEPTED)
                    .body(Full::new(Bytes::from(
                        r#"{"code":"333334","statementHandle":"h-to","statementStatusUrl":"/api/v2/statements/h-to"}"#,
                    )))
                    .unwrap(),
                "/api/v2/statements/h-to" => Response::builder()
                    .status(StatusCode::ACCEPTED)
                    .body(Full::new(Bytes::from(
                        r#"{"code":"333334","statementHandle":"h-to"}"#,
                    )))
                    .unwrap(),
                "/api/v2/statements/h-to/cancel" => {
                    cancel_srv.store(true, Ordering::SeqCst);
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from(r#"{"code":"090001"}"#)))
                        .unwrap()
                }
                _ => Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            }
        }
    })
    .await;

    let base_url = derive_base_url("acct", Some(&format!("http://{api_addr}"))).unwrap();
    let cfg = SnowflakeClientConfig::new(
        "acct",
        base_url,
        SnowflakeAuthConfig::OAuth {
            token: "tok".into(),
        },
    )
    .unwrap();
    let client = SnowflakeClient::new(cfg).unwrap();
    let opts = SnowflakeQueryOptions {
        query_timeout_ms: Some(15),
        ..SnowflakeQueryOptions::default()
    };
    let err = client
        .execute_statement("SELECT slow()", &opts)
        .await
        .expect_err("must time out");
    assert!(matches!(err, SnowflakeError::Timeout(_)));
    assert!(cancel_seen.load(Ordering::SeqCst));

    api_srv.abort();
}

#[tokio::test]
async fn rest_partition_fallback_mismatched_schema_and_cross_origin_status_url() {
    let p0_ipc = Arc::new(BASE64_STD.encode(encode_batch_ipc(&make_batch(&[1], &[Some("a")]))));
    let p1_ipc = Arc::new(BASE64_STD.encode(encode_batch_ipc(&make_batch(&[2], &[Some("b")]))));
    let bad_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("wrong_col", DataType::Int64, false),
    ]));
    let bad_batch = RecordBatch::try_new(
        bad_schema,
        vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(Int64Array::from(vec![4])),
        ],
    )
    .unwrap();
    let bad_ipc = Arc::new(BASE64_STD.encode(encode_batch_ipc(&bad_batch)));

    let attacker_hits = Arc::new(AtomicUsize::new(0));
    let attacker_hits_srv = Arc::clone(&attacker_hits);
    let (attacker_addr, attacker_srv) = spawn_mock_server(move |_req: Request<Incoming>| {
        let hits = Arc::clone(&attacker_hits_srv);
        async move {
            hits.fetch_add(1, Ordering::SeqCst);
            Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from(r#"{"code":"090001"}"#)))
                .unwrap()
        }
    })
    .await;

    let p0_s = Arc::clone(&p0_ipc);
    let p1_s = Arc::clone(&p1_ipc);
    let bad_s = Arc::clone(&bad_ipc);
    let (api_addr, api_srv) = spawn_mock_server(move |req: Request<Incoming>| {
        let p0 = Arc::clone(&p0_s);
        let p1 = Arc::clone(&p1_s);
        let bad = Arc::clone(&bad_s);
        async move {
            let path = req.uri().path().to_string();
            let query = req.uri().query().unwrap_or("").to_string();
            let body = req.into_body().collect().await.unwrap().to_bytes();

            if path == "/api/v2/statements" {
                let req_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let sql = req_json["statement"].as_str().unwrap_or("");
                if sql.contains("CROSS_ORIGIN") {
                    let resp = serde_json::json!({
                        "code": "333334",
                        "statementHandle": "h-xorig",
                        "statementStatusUrl": format!("http://{attacker_addr}/api/v2/statements/h-xorig")
                    });
                    return Response::builder()
                        .status(StatusCode::ACCEPTED)
                        .body(Full::new(Bytes::from(resp.to_string())))
                        .unwrap();
                }
                let handle = if sql.contains("BAD_SCHEMA") {
                    "h-bad"
                } else {
                    "h-restpart"
                };
                let resp = serde_json::json!({
                    "code": "090001",
                    "statementHandle": handle,
                    "resultSetMetaData": {
                        "numRows": 2,
                        "format": "arrow",
                        "partitionInfo": [
                            {"rowCount": 1},
                            {"rowCount": 1}
                        ],
                        "rowType": [
                            {"name": "id", "type": "fixed", "scale": 0, "precision": 18, "nullable": false},
                            {"name": "name", "type": "text", "nullable": true}
                        ]
                    },
                    "rowsetBase64": *p0
                });
                return Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(resp.to_string())))
                    .unwrap();
            }

            if path == "/api/v2/statements/h-restpart" && query == "partition=1" {
                let resp = serde_json::json!({
                    "code": "090001",
                    "statementHandle": "h-restpart",
                    "rowsetBase64": *p1
                });
                return Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(resp.to_string())))
                    .unwrap();
            }

            if path == "/api/v2/statements/h-bad" && query == "partition=1" {
                let resp = serde_json::json!({
                    "code": "090001",
                    "statementHandle": "h-bad",
                    "rowsetBase64": *bad
                });
                return Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(resp.to_string())))
                    .unwrap();
            }

            Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::new()))
                .unwrap()
        }
    })
    .await;

    let base_url = derive_base_url("acct", Some(&format!("http://{api_addr}"))).unwrap();
    let cfg = SnowflakeClientConfig::new(
        "acct",
        base_url,
        SnowflakeAuthConfig::OAuth {
            token: "tok".into(),
        },
    )
    .unwrap();
    let client = SnowflakeClient::new(cfg).unwrap();

    // 1. REST ?partition=1 fallback works cleanly
    let res = client
        .execute_statement("SELECT REST_PART", &SnowflakeQueryOptions::default())
        .await
        .expect("rest partition fallback");
    assert_eq!(res.rows.len(), 2);

    // 2. Mismatched partition 1 schema rejected
    let bad_err = client
        .execute_statement("SELECT BAD_SCHEMA", &SnowflakeQueryOptions::default())
        .await
        .expect_err("mismatched schema must error");
    assert!(matches!(bad_err, SnowflakeError::Codec(_)));

    // 3. Cross-origin statementStatusUrl rejected and attacker never contacted
    let xorig_err = client
        .execute_statement("SELECT CROSS_ORIGIN", &SnowflakeQueryOptions::default())
        .await
        .expect_err("cross-origin status url must error");
    assert!(matches!(xorig_err, SnowflakeError::InvalidArgument(_)));
    assert_eq!(attacker_hits.load(Ordering::SeqCst), 0);

    api_srv.abort();
    attacker_srv.abort();
}

#[cfg(feature = "pyo3")]
#[test]
fn pyo3_sync_and_async_clients_and_cursors_roundtrip() {
    use std::ffi::CString;

    use pyo3::prelude::*;
    use pyo3::types::{PyDict, PyModule};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let (api_addr, api_srv) = rt.block_on(spawn_mock_server(|req: Request<Incoming>| async move {
        match req.uri().path() {
            "/api/v2/statements" => {
                let body = serde_json::json!({
                    "code": "090001",
                    "statementHandle": "h-py",
                    "resultSetMetaData": {
                        "numRows": 2,
                        "format": "jsonv2",
                        "rowType": [
                            {"name": "ID", "type": "fixed", "scale": 0, "precision": 18, "nullable": false},
                            {"name": "NAME", "type": "text", "nullable": true}
                        ]
                    },
                    "data": [["1", "alpha"], ["2", "beta"]]
                });
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(body.to_string())))
                    .unwrap()
            }
            _ => Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from(r#"{"code":"090001"}"#)))
                .unwrap(),
        }
    }));

    Python::initialize();
    Python::attach(|py| {
        let native = PyModule::new(py, "_native").expect("module");
        _snowflake::_snowflake(&native).expect("init _snowflake");
        let gil_used: bool = native.getattr("GIL_USED").unwrap().extract().unwrap();
        assert!(!gil_used);

        let globals = PyDict::new(py);
        globals.set_item("native", &native).unwrap();
        globals
            .set_item("endpoint", format!("http://{api_addr}"))
            .unwrap();

        let script = CString::new(concat!(
            "import asyncio\n",
            "sync_client = native.SyncSnowflakeClient('acct', token='tok', host=endpoint)\n",
            "rows = sync_client.fetch_rows('SELECT 1')\n",
            "assert rows == [(1, 'alpha'), (2, 'beta')], rows\n",
            "arrow_cur = sync_client.query_arrow('SELECT 1')\n",
            "assert arrow_cur.row_count == 2\n",
            "arrow_cur.close()\n",
            "cur = sync_client.cursor()\n",
            "cur.execute('SELECT 1')\n",
            "assert cur.fetchone() == (1, 'alpha')\n",
            "assert cur.fetchall() == [(2, 'beta')]\n",
            "assert cur.statement_handle == 'h-py'\n",
            "cur.close()\n",
            "sync_client.close()\n",
            "assert sync_client.closed\n",
            "async def run_async():\n",
            "    ac = native.AsyncSnowflakeClient('acct', token='tok', host=endpoint)\n",
            "    arows = await ac.fetch_rows('SELECT 1')\n",
            "    assert arows == [(1, 'alpha'), (2, 'beta')], arows\n",
            "    aarrow = await ac.query_arrow('SELECT 1')\n",
            "    assert aarrow.row_count == 2\n",
            "    aarrow.close()\n",
            "    acur = ac.cursor()\n",
            "    await acur.execute('SELECT 1')\n",
            "    first = await acur.fetchone()\n",
            "    rest = await acur.fetchall()\n",
            "    assert first == (1, 'alpha') and rest == [(2, 'beta')]\n",
            "    await acur.close()\n",
            "    await ac.close()\n",
            "    assert ac.closed\n",
            "asyncio.run(run_async())\n",
        ))
        .unwrap();
        py.run(&script, Some(&globals), None)
            .expect("python roundtrip");
    });

    api_srv.abort();
}
