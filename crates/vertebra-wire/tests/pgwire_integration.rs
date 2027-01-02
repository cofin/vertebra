#![cfg(feature = "pgwire")]

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use arrow_array::{Decimal128Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::{BufMut, Bytes, BytesMut};
use rcgen::generate_simple_self_signed;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_postgres::{Config as PgClientConfig, NoTls};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use vertebra_db::postgres::{
    Format, INT4_OID, NUMERIC_OID, VARCHAR_OID, VERTEBRA_PG_MAX_LENGTH_KEY,
};
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, ChannelArrowStreamSource, TransportError,
    VecArrowStreamSource,
};
use vertebra_http::config::TlsConfig;
use vertebra_http::tls::TlsAcceptor;

use _wire::pgwire::protocol::{
    CANCEL_REQUEST_CODE, GSSENC_REQUEST_CODE, PROTOCOL_VERSION_3_0, SSL_REQUEST_CODE,
    read_startup_packet,
};
use _wire::pgwire::session::{ActiveCancelSlot, PgWireSession};
use _wire::pgwire::{
    AuthProvider, CatalogProvider, DEFAULT_SCRAM_ITERATIONS, DefaultCatalogProvider,
    PgQueryOutcome, PgWireConfig, PgWireError, PgWireServer, PreparedPlan, QueryExecutor,
    SessionInfo, StaticAuthProvider, TrustAuthProvider,
};

fn make_test_schema() -> SchemaRef {
    let mut varchar_meta = HashMap::new();
    varchar_meta.insert(VERTEBRA_PG_MAX_LENGTH_KEY.to_string(), "32".to_string());
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("code", DataType::Utf8, true).with_metadata(varchar_meta),
    ]))
}

fn make_test_batches(schema: &SchemaRef) -> Vec<RecordBatch> {
    let b1 = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("alpha"), None])),
        ],
    )
    .unwrap();
    let b2 = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int32Array::from(vec![3, 4])),
            Arc::new(StringArray::from(vec![Some("gamma"), Some("delta")])),
        ],
    )
    .unwrap();
    vec![b1, b2]
}

struct FlagCancelHandle {
    cancelled: Arc<AtomicBool>,
    notify: tokio::sync::Notify,
}

impl FlagCancelHandle {
    fn new() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            notify: tokio::sync::Notify::new(),
        }
    }
}

impl CancelHandle for FlagCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.cancelled.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
        Box::pin(async { Ok(()) })
    }
}

struct MockExecutor {
    schema: SchemaRef,
    cancel_handle: Arc<FlagCancelHandle>,
}

impl MockExecutor {
    fn new() -> Self {
        Self {
            schema: make_test_schema(),
            cancel_handle: Arc::new(FlagCancelHandle::new()),
        }
    }
}

impl QueryExecutor for MockExecutor {
    fn prepare(
        &self,
        _session: &SessionInfo,
        sql: &str,
        param_oids: &[u32],
    ) -> BoxFuture<'_, Result<PreparedPlan, PgWireError>> {
        let sql = sql.to_string();
        let param_oids = param_oids.to_vec();
        let schema = Arc::clone(&self.schema);
        Box::pin(async move {
            if sql.contains("FAIL_PARSE") {
                return Err(PgWireError::query("42601", "syntax error in FAIL_PARSE"));
            }
            let result_schema = if sql.trim_start().to_ascii_uppercase().starts_with("SET ") {
                None
            } else {
                Some(schema)
            };
            Ok(PreparedPlan {
                sql,
                param_oids,
                result_schema,
            })
        })
    }

    fn execute_simple(
        &self,
        _session: &SessionInfo,
        sql: &str,
    ) -> BoxFuture<'_, Result<PgQueryOutcome, PgWireError>> {
        let sql = sql.to_string();
        let schema = Arc::clone(&self.schema);
        let cancel_handle = Arc::clone(&self.cancel_handle);
        Box::pin(async move {
            if sql.contains("FAIL_EXEC") {
                return Err(PgWireError::query("42000", "forced execution failure"));
            }
            if sql.contains("DECIMAL_QUERY") {
                let dec_schema = Arc::new(Schema::new(vec![Field::new(
                    "amount",
                    DataType::Decimal128(10, 2),
                    true,
                )]));
                let arr = Decimal128Array::from(vec![Some(12_345i128), Some(-7i128), None])
                    .with_precision_and_scale(10, 2)
                    .unwrap();
                let batch =
                    RecordBatch::try_new(Arc::clone(&dec_schema), vec![Arc::new(arr)]).unwrap();
                let stream: Box<dyn ArrowStreamSource> = Box::new(VecArrowStreamSource::new(
                    Arc::clone(&dec_schema),
                    vec![batch],
                ));
                return Ok(PgQueryOutcome::Rows {
                    schema: dec_schema,
                    stream,
                    command_tag: "SELECT".to_string(),
                });
            }
            if sql.contains("PORTAL_CANCEL") {
                let (tx, rx) = mpsc::channel(2);
                let first_batch = make_test_batches(&schema).remove(0);
                let _ = tx.send(Ok(first_batch)).await;
                let cancel_clone = Arc::clone(&cancel_handle);
                tokio::spawn(async move {
                    cancel_clone.notify.notified().await;
                    let _ = tx.send(Err(TransportError::Cancelled)).await;
                });
                let stream: Box<dyn ArrowStreamSource> = Box::new(ChannelArrowStreamSource::new(
                    Arc::clone(&schema),
                    rx,
                    Some(cancel_handle),
                ));
                return Ok(PgQueryOutcome::Rows {
                    schema,
                    stream,
                    command_tag: "SELECT".to_string(),
                });
            }
            if sql.contains("SLOW_CANCEL") {
                let (tx, rx) = mpsc::channel(1);
                let cancel_clone = Arc::clone(&cancel_handle);
                tokio::spawn(async move {
                    cancel_clone.notify.notified().await;
                    let _ = tx.send(Err(TransportError::Cancelled)).await;
                });
                let stream: Box<dyn ArrowStreamSource> = Box::new(ChannelArrowStreamSource::new(
                    Arc::clone(&schema),
                    rx,
                    Some(cancel_handle),
                ));
                return Ok(PgQueryOutcome::Rows {
                    schema,
                    stream,
                    command_tag: "SELECT".to_string(),
                });
            }
            let batches = make_test_batches(&schema);
            let stream: Box<dyn ArrowStreamSource> =
                Box::new(VecArrowStreamSource::new(Arc::clone(&schema), batches));
            Ok(PgQueryOutcome::Rows {
                schema,
                stream,
                command_tag: "SELECT".to_string(),
            })
        })
    }

    fn execute_portal(
        &self,
        session: &SessionInfo,
        plan: &PreparedPlan,
        _params: &[Option<Bytes>],
        _param_formats: &[Format],
    ) -> BoxFuture<'_, Result<PgQueryOutcome, PgWireError>> {
        if plan.result_schema.is_none() {
            return Box::pin(async {
                Ok(PgQueryOutcome::CommandComplete {
                    tag: "SET".to_string(),
                })
            });
        }
        self.execute_simple(session, &plan.sql)
    }
}

#[derive(Clone)]
struct RustlsMakeTls {
    connector: TlsConnector,
}

struct RustlsTlsConnect {
    connector: TlsConnector,
    domain: String,
}

struct RustlsStreamWrapper<S>(TlsStream<S>);

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for RustlsStreamWrapper<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for RustlsStreamWrapper<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> tokio_postgres::tls::TlsStream for RustlsStreamWrapper<S> {
    fn channel_binding(&self) -> tokio_postgres::tls::ChannelBinding {
        tokio_postgres::tls::ChannelBinding::none()
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> MakeTlsConnect<S> for RustlsMakeTls {
    type Stream = RustlsStreamWrapper<S>;
    type TlsConnect = RustlsTlsConnect;
    type Error = std::io::Error;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        Ok(RustlsTlsConnect {
            connector: self.connector.clone(),
            domain: domain.to_string(),
        })
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> TlsConnect<S> for RustlsTlsConnect {
    type Stream = RustlsStreamWrapper<S>;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Stream, Self::Error>> + Send>>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(async move {
            let server_name = ServerName::try_from(self.domain)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
            let tls_stream = self.connector.connect(server_name, stream).await?;
            Ok(RustlsStreamWrapper(tls_stream))
        })
    }
}

fn push_frontend_frame(buf: &mut BytesMut, tag: u8, payload: &[u8]) {
    buf.put_u8(tag);
    buf.put_i32((payload.len() + 4) as i32);
    buf.extend_from_slice(payload);
}

async fn read_backend_frame<R: AsyncRead + Unpin>(reader: &mut R) -> (u8, Vec<u8>) {
    let mut header = [0u8; 5];
    reader.read_exact(&mut header).await.unwrap();
    let tag = header[0];
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    let mut body = vec![0u8; len - 4];
    reader.read_exact(&mut body).await.unwrap();
    (tag, body)
}

#[tokio::test]
async fn duplex_portal_suspension_mixed_formats_and_error_recovery() {
    let (mut client, mut server_io) = tokio::io::duplex(65_536);
    let executor = Arc::new(MockExecutor::new());
    let catalog: Arc<dyn CatalogProvider> = Arc::new(DefaultCatalogProvider::new());
    let info = SessionInfo {
        user: "tester".to_string(),
        database: "testdb".to_string(),
        params: vec![],
        backend_pid: 7,
        is_tls: false,
        peer_addr: None,
    };
    let cancel_slot = Arc::new(ActiveCancelSlot::new());
    let mut session = PgWireSession::new(info, catalog, executor, 1024 * 1024, cancel_slot);

    let server_task = tokio::spawn(async move {
        session.run(&mut server_io).await.unwrap();
    });

    let mut req = BytesMut::new();
    let mut parse_payload = BytesMut::new();
    parse_payload.extend_from_slice(b"s1\0SELECT id, code FROM items\0");
    parse_payload.put_i16(0);
    push_frontend_frame(&mut req, b'P', &parse_payload);

    let mut bind_payload = BytesMut::new();
    bind_payload.extend_from_slice(b"p1\0s1\0");
    bind_payload.put_i16(0);
    bind_payload.put_i16(0);
    bind_payload.put_i16(2);
    bind_payload.put_i16(1);
    bind_payload.put_i16(0);
    push_frontend_frame(&mut req, b'B', &bind_payload);

    push_frontend_frame(&mut req, b'D', b"Pp1\0");

    let mut exec1 = BytesMut::new();
    exec1.extend_from_slice(b"p1\0");
    exec1.put_i32(2);
    push_frontend_frame(&mut req, b'E', &exec1);
    push_frontend_frame(&mut req, b'H', &[]);
    client.write_all(&req).await.unwrap();

    assert_eq!(read_backend_frame(&mut client).await.0, b'1');
    assert_eq!(read_backend_frame(&mut client).await.0, b'2');
    let (rd_tag, rd_body) = read_backend_frame(&mut client).await;
    assert_eq!(rd_tag, b'T');
    assert_eq!(i16::from_be_bytes([rd_body[0], rd_body[1]]), 2);

    let (row1_tag, row1_body) = read_backend_frame(&mut client).await;
    assert_eq!(row1_tag, b'D');
    assert_eq!(i16::from_be_bytes([row1_body[0], row1_body[1]]), 2);
    assert_eq!(
        i32::from_be_bytes([row1_body[2], row1_body[3], row1_body[4], row1_body[5]]),
        4
    );
    assert_eq!(
        i32::from_be_bytes([row1_body[6], row1_body[7], row1_body[8], row1_body[9]]),
        1
    );
    assert_eq!(
        i32::from_be_bytes([row1_body[10], row1_body[11], row1_body[12], row1_body[13]]),
        5
    );
    assert_eq!(&row1_body[14..19], b"alpha");

    let (row2_tag, row2_body) = read_backend_frame(&mut client).await;
    assert_eq!(row2_tag, b'D');
    assert_eq!(
        i32::from_be_bytes([row2_body[6], row2_body[7], row2_body[8], row2_body[9]]),
        2
    );
    assert_eq!(
        i32::from_be_bytes([row2_body[10], row2_body[11], row2_body[12], row2_body[13]]),
        -1
    );

    assert_eq!(read_backend_frame(&mut client).await.0, b's');

    let mut req2 = BytesMut::new();
    let mut exec2 = BytesMut::new();
    exec2.extend_from_slice(b"p1\0");
    exec2.put_i32(0);
    push_frontend_frame(&mut req2, b'E', &exec2);
    push_frontend_frame(&mut req2, b'C', b"Pp1\0");
    push_frontend_frame(&mut req2, b'C', b"Pnonexistent\0");
    push_frontend_frame(&mut req2, b'S', &[]);
    client.write_all(&req2).await.unwrap();

    assert_eq!(read_backend_frame(&mut client).await.0, b'D');
    assert_eq!(read_backend_frame(&mut client).await.0, b'D');
    let (cc_tag, cc_body) = read_backend_frame(&mut client).await;
    assert_eq!(cc_tag, b'C');
    assert_eq!(cc_body, b"SELECT 4\0");
    assert_eq!(read_backend_frame(&mut client).await.0, b'3');
    assert_eq!(read_backend_frame(&mut client).await.0, b'3');
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    let mut err_req = BytesMut::new();
    let mut bad_parse = BytesMut::new();
    bad_parse.extend_from_slice(b"\0FAIL_PARSE\0");
    bad_parse.put_i16(0);
    push_frontend_frame(&mut err_req, b'P', &bad_parse);
    push_frontend_frame(&mut err_req, b'D', b"S\0");
    push_frontend_frame(&mut err_req, b'S', &[]);
    push_frontend_frame(&mut err_req, b'X', &[]);
    client.write_all(&err_req).await.unwrap();

    let (err_tag, err_body) = read_backend_frame(&mut client).await;
    assert_eq!(err_tag, b'E');
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C42601\0"));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    server_task.await.unwrap();
}

#[tokio::test]
async fn loopback_scram_sha256_simple_extended_and_varchar_typmod() {
    let auth: Arc<dyn AuthProvider> = Arc::new(
        StaticAuthProvider::scram_from_passwords(
            [("alice", "s3cr3t-pass")],
            DEFAULT_SCRAM_ITERATIONS,
        )
        .unwrap(),
    );
    let catalog: Arc<dyn CatalogProvider> = Arc::new(DefaultCatalogProvider::new());
    let executor = Arc::new(MockExecutor::new());

    let cfg = PgWireConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        ..PgWireConfig::default()
    };
    let server = PgWireServer::bind(cfg, auth, catalog, executor).unwrap();
    let addr = server.local_addr().unwrap();
    let (tx_shutdown, rx_shutdown) = watch::channel(false);
    let server_task = tokio::spawn(async move {
        let _ = server.serve(rx_shutdown).await;
    });

    let mut bad_cfg = PgClientConfig::new();
    bad_cfg
        .host(addr.ip().to_string())
        .port(addr.port())
        .user("alice")
        .password("wrong-password")
        .dbname("analytics");
    let bad_err = bad_cfg
        .connect(NoTls)
        .await
        .err()
        .expect("wrong SCRAM password must fail");
    assert_eq!(
        bad_err.code(),
        Some(&tokio_postgres::error::SqlState::INVALID_PASSWORD)
    );

    let mut ok_cfg = PgClientConfig::new();
    ok_cfg
        .host(addr.ip().to_string())
        .port(addr.port())
        .user("alice")
        .password("s3cr3t-pass")
        .dbname("analytics");
    let (client, connection) = ok_cfg.connect(NoTls).await.unwrap();
    let conn_task = tokio::spawn(async move {
        let _ = connection.await;
    });

    let simple_msgs = client
        .simple_query("SELECT id, code FROM items")
        .await
        .unwrap();
    let mut simple_rows = Vec::new();
    for msg in simple_msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(r) = msg {
            simple_rows.push((r.get(0).map(str::to_string), r.get(1).map(str::to_string)));
        }
    }
    assert_eq!(
        simple_rows,
        vec![
            (Some("1".to_string()), Some("alpha".to_string())),
            (Some("2".to_string()), None),
            (Some("3".to_string()), Some("gamma".to_string())),
            (Some("4".to_string()), Some("delta".to_string())),
        ]
    );

    let stmt = client.prepare("SELECT id, code FROM items").await.unwrap();
    assert_eq!(stmt.columns().len(), 2);
    assert_eq!(stmt.columns()[1].type_().oid(), VARCHAR_OID);
    assert_eq!(stmt.columns()[1].type_modifier(), 36);

    let rows = client.query(&stmt, &[]).await.unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].get::<_, i32>(0), 1);
    assert_eq!(
        rows[0].get::<_, Option<String>>(1).as_deref(),
        Some("alpha")
    );
    assert_eq!(rows[1].get::<_, Option<String>>(1), None);
    assert_eq!(rows[3].get::<_, i32>(0), 4);
    assert_eq!(
        rows[3].get::<_, Option<String>>(1).as_deref(),
        Some("delta")
    );

    drop(client);
    let _ = conn_task.await;
    let _ = tx_shutdown.send(true);
    let _ = server_task.await;
}

#[tokio::test]
async fn loopback_starttls_cleartext_and_require_tls_rejection() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cert = generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_pem = cert.cert.pem();
    let key_pem = cert.signing_key.serialize_pem();
    let cert_der = CertificateDer::from(cert.cert.der().to_vec());

    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("server.crt");
    let key_path = dir.path().join("server.key");
    std::fs::write(&cert_path, &cert_pem).unwrap();
    std::fs::write(&key_path, &key_pem).unwrap();

    let tls_cfg = TlsConfig {
        cert_path,
        key_path,
        ..TlsConfig::default()
    };
    let acceptor = TlsAcceptor::from_config_with_alpn(&tls_cfg, vec![]).unwrap();

    let mut users = HashMap::new();
    users.insert("bob".to_string(), "clear-pass".to_string());
    let auth: Arc<dyn AuthProvider> = Arc::new(StaticAuthProvider::cleartext(users));
    let catalog: Arc<dyn CatalogProvider> = Arc::new(DefaultCatalogProvider::new());
    let executor = Arc::new(MockExecutor::new());

    let cfg = PgWireConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        tls: Some(acceptor),
        require_tls: true,
        ..PgWireConfig::default()
    };
    let server = PgWireServer::bind(cfg, auth, catalog, executor).unwrap();
    let addr = server.local_addr().unwrap();
    let (tx_shutdown, rx_shutdown) = watch::channel(false);
    let server_task = tokio::spawn(async move {
        let _ = server.serve(rx_shutdown).await;
    });

    let mut plain_cfg = PgClientConfig::new();
    plain_cfg
        .host("localhost")
        .port(addr.port())
        .user("bob")
        .password("clear-pass")
        .dbname("analytics");
    let plain_err = plain_cfg
        .connect(NoTls)
        .await
        .err()
        .expect("plaintext connection must fail when require_tls=true");
    assert_eq!(
        plain_err.code(),
        Some(&tokio_postgres::error::SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
    );

    let mut roots = RootCertStore::empty();
    roots.add(cert_der).unwrap();
    let client_tls = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let make_tls = RustlsMakeTls {
        connector: TlsConnector::from(Arc::new(client_tls)),
    };

    let (client, connection) = plain_cfg.connect(make_tls).await.unwrap();
    let conn_task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let rows = client
        .query("SELECT id, code FROM items", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].get::<_, i32>(0), 1);

    drop(client);
    let _ = conn_task.await;
    let _ = tx_shutdown.send(true);
    let _ = server_task.await;
}

#[tokio::test]
async fn loopback_cancel_request_triggers_cancel_handle() {
    let auth: Arc<dyn AuthProvider> = Arc::new(TrustAuthProvider);
    let catalog: Arc<dyn CatalogProvider> = Arc::new(DefaultCatalogProvider::new());
    let executor = Arc::new(MockExecutor::new());
    let cancel_flag = Arc::clone(&executor.cancel_handle.cancelled);

    let cfg = PgWireConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        ..PgWireConfig::default()
    };
    let server = PgWireServer::bind(cfg, auth, catalog, executor).unwrap();
    let addr = server.local_addr().unwrap();
    let (tx_shutdown, rx_shutdown) = watch::channel(false);
    let server_task = tokio::spawn(async move {
        let _ = server.serve(rx_shutdown).await;
    });

    let mut conn = TcpStream::connect(addr).await.unwrap();
    let mut startup = BytesMut::new();
    let mut body = BytesMut::new();
    body.put_i32(PROTOCOL_VERSION_3_0);
    body.extend_from_slice(b"user\0tester\0database\0testdb\0\0");
    startup.put_i32((body.len() + 4) as i32);
    startup.extend_from_slice(&body);
    conn.write_all(&startup).await.unwrap();

    let mut backend_pid = 0i32;
    let mut secret_key = 0i32;
    loop {
        let (tag, payload) = read_backend_frame(&mut conn).await;
        if tag == b'K' {
            backend_pid = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            secret_key = i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
        } else if tag == b'Z' {
            break;
        }
    }
    assert!(backend_pid > 0);

    let mut query = BytesMut::new();
    push_frontend_frame(&mut query, b'Q', b"SELECT SLOW_CANCEL\0");
    conn.write_all(&query).await.unwrap();

    let (rd_tag, _) = read_backend_frame(&mut conn).await;
    assert_eq!(rd_tag, b'T');

    let mut cancel_conn = TcpStream::connect(addr).await.unwrap();
    let mut cancel_pkt = BytesMut::new();
    cancel_pkt.put_i32(16);
    cancel_pkt.put_i32(CANCEL_REQUEST_CODE);
    cancel_pkt.put_i32(backend_pid);
    cancel_pkt.put_i32(secret_key);
    cancel_conn.write_all(&cancel_pkt).await.unwrap();
    drop(cancel_conn);

    let (err_tag, err_body) = read_backend_frame(&mut conn).await;
    assert_eq!(err_tag, b'E');
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C57014\0"));
    assert!(cancel_flag.load(Ordering::SeqCst));
    assert_eq!(read_backend_frame(&mut conn).await, (b'Z', vec![b'I']));

    let _ = tx_shutdown.send(true);
    let _ = server_task.await;
}

#[tokio::test]
async fn startup_packet_helper_rejects_ssl_length_mismatch() {
    let mut buf = BytesMut::new();
    buf.put_i32(12);
    buf.put_i32(SSL_REQUEST_CODE);
    buf.put_i32(0);
    let mut cursor = std::io::Cursor::new(buf.to_vec());
    let err = read_startup_packet(&mut cursor, 1024).await.unwrap_err();
    assert_eq!(err.sqlstate(), "08P01");
}

fn build_startup_frame(user: &str, database: &str) -> BytesMut {
    let mut body = BytesMut::new();
    body.put_i32(PROTOCOL_VERSION_3_0);
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.put_u8(0);
    body.extend_from_slice(b"database\0");
    body.extend_from_slice(database.as_bytes());
    body.put_u8(0);
    body.put_u8(0);
    let mut frame = BytesMut::new();
    frame.put_i32((body.len() + 4) as i32);
    frame.extend_from_slice(&body);
    frame
}

fn parse_row_description(body: &[u8]) -> Vec<(String, u32, i16, i32, i16)> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut pos = 2usize;
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        let nul = body[pos..].iter().position(|&b| b == 0).unwrap();
        let name = std::str::from_utf8(&body[pos..pos + nul])
            .unwrap()
            .to_string();
        pos += nul + 1;
        pos += 6;
        let oid = u32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        let typlen = i16::from_be_bytes([body[pos], body[pos + 1]]);
        pos += 2;
        let typmod = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        let fmt = i16::from_be_bytes([body[pos], body[pos + 1]]);
        pos += 2;
        cols.push((name, oid, typlen, typmod, fmt));
    }
    assert_eq!(pos, body.len());
    cols
}

fn parse_text_data_row(body: &[u8]) -> Vec<Option<String>> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut pos = 2usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let len = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        if len == -1 {
            out.push(None);
        } else {
            let end = pos + len as usize;
            out.push(Some(
                std::str::from_utf8(&body[pos..end]).unwrap().to_string(),
            ));
            pos = end;
        }
    }
    assert_eq!(pos, body.len());
    out
}

#[tokio::test]
async fn duplex_slow_cancel_row_description_flushes_and_unknown_cancel_is_silent() {
    let auth: Arc<dyn AuthProvider> = Arc::new(TrustAuthProvider);
    let catalog: Arc<dyn CatalogProvider> = Arc::new(DefaultCatalogProvider::new());
    let executor = Arc::new(MockExecutor::new());
    let cancel_flag = Arc::clone(&executor.cancel_handle.cancelled);
    let svc =
        PgWireServer::build_service(PgWireConfig::default(), auth, catalog, executor).unwrap();

    let (mut client, server_io) = tokio::io::duplex(65_536);
    let svc_clone = svc.clone();
    let server_task = tokio::spawn(async move {
        let _ = svc_clone.handle_stream(server_io).await;
    });

    client
        .write_all(&build_startup_frame("tester", "testdb"))
        .await
        .unwrap();
    let mut backend_pid = 0i32;
    let mut secret_key = 0i32;
    loop {
        let (tag, payload) = read_backend_frame(&mut client).await;
        if tag == b'K' {
            backend_pid = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            secret_key = i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
        } else if tag == b'Z' {
            break;
        }
    }
    assert!(backend_pid > 0);

    let mut q = BytesMut::new();
    push_frontend_frame(&mut q, b'Q', b"SELECT SLOW_CANCEL\0");
    client.write_all(&q).await.unwrap();

    let (rd_tag, rd_body) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        read_backend_frame(&mut client),
    )
    .await
    .expect("RowDescription must flush before awaiting next_batch()");
    assert_eq!(rd_tag, b'T');
    let cols = parse_row_description(&rd_body);
    assert_eq!(
        cols,
        vec![
            ("id".to_string(), INT4_OID, 4, -1, 0),
            ("code".to_string(), VARCHAR_OID, -1, 36, 0),
        ]
    );

    let (mut bad_cancel_client, bad_cancel_server) = tokio::io::duplex(1024);
    let svc_bad = svc.clone();
    let bad_task = tokio::spawn(async move {
        svc_bad.handle_stream(bad_cancel_server).await.unwrap();
    });
    let mut bad_cancel_pkt = BytesMut::new();
    bad_cancel_pkt.put_i32(16);
    bad_cancel_pkt.put_i32(CANCEL_REQUEST_CODE);
    bad_cancel_pkt.put_i32(backend_pid);
    bad_cancel_pkt.put_i32(secret_key.wrapping_add(1));
    bad_cancel_client.write_all(&bad_cancel_pkt).await.unwrap();
    let mut silent_buf = Vec::new();
    bad_cancel_client
        .read_to_end(&mut silent_buf)
        .await
        .unwrap();
    assert!(silent_buf.is_empty());
    bad_task.await.unwrap();
    assert!(!cancel_flag.load(Ordering::SeqCst));

    let (mut cancel_client, cancel_server) = tokio::io::duplex(1024);
    let svc_good = svc.clone();
    let good_task = tokio::spawn(async move {
        svc_good.handle_stream(cancel_server).await.unwrap();
    });
    let mut cancel_pkt = BytesMut::new();
    cancel_pkt.put_i32(16);
    cancel_pkt.put_i32(CANCEL_REQUEST_CODE);
    cancel_pkt.put_i32(backend_pid);
    cancel_pkt.put_i32(secret_key);
    cancel_client.write_all(&cancel_pkt).await.unwrap();
    good_task.await.unwrap();

    let (err_tag, err_body) = read_backend_frame(&mut client).await;
    assert_eq!(err_tag, b'E');
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C57014\0"));
    assert!(cancel_flag.load(Ordering::SeqCst));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    let mut term = BytesMut::new();
    push_frontend_frame(&mut term, b'X', &[]);
    client.write_all(&term).await.unwrap();
    server_task.await.unwrap();
}

#[tokio::test]
async fn duplex_extended_errors_describe_empty_decimal_limits_and_portal_overwrite() {
    let executor = Arc::new(MockExecutor::new());
    let cancel_flag = Arc::clone(&executor.cancel_handle.cancelled);
    let catalog: Arc<dyn CatalogProvider> = Arc::new(DefaultCatalogProvider::new());
    let info = SessionInfo {
        user: "tester".to_string(),
        database: "testdb".to_string(),
        params: vec![],
        backend_pid: 9,
        is_tls: false,
        peer_addr: None,
    };
    let cancel_slot = Arc::new(ActiveCancelSlot::new());
    let mut session =
        PgWireSession::new(info, catalog, executor, 1024 * 1024, cancel_slot).with_limits(2, 2);

    let (mut client, mut server_io) = tokio::io::duplex(65_536);
    let server_task = tokio::spawn(async move { session.run(&mut server_io).await });

    let mut req = BytesMut::new();
    push_frontend_frame(&mut req, b'Q', b" ; ; \0");
    client.write_all(&req).await.unwrap();
    assert_eq!(read_backend_frame(&mut client).await, (b'I', vec![]));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    push_frontend_frame(&mut req, b'Q', b"SELECT DECIMAL_QUERY\0");
    client.write_all(&req).await.unwrap();
    let (rd_tag, rd_body) = read_backend_frame(&mut client).await;
    assert_eq!(rd_tag, b'T');
    let dec_cols = parse_row_description(&rd_body);
    assert_eq!(dec_cols[0].0, "amount");
    assert_eq!(dec_cols[0].1, NUMERIC_OID);
    let (r1_tag, r1_body) = read_backend_frame(&mut client).await;
    assert_eq!(r1_tag, b'D');
    assert_eq!(
        parse_text_data_row(&r1_body),
        vec![Some("123.45".to_string())]
    );
    let (_, r2_body) = read_backend_frame(&mut client).await;
    assert_eq!(
        parse_text_data_row(&r2_body),
        vec![Some("-0.07".to_string())]
    );
    let (_, r3_body) = read_backend_frame(&mut client).await;
    assert_eq!(parse_text_data_row(&r3_body), vec![None]);
    assert_eq!(read_backend_frame(&mut client).await.0, b'C');
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    let mut p_s1 = BytesMut::new();
    p_s1.extend_from_slice(b"s1\0SELECT id, code FROM items\0");
    p_s1.put_i16(1);
    p_s1.put_u32(INT4_OID);
    push_frontend_frame(&mut req, b'P', &p_s1);
    push_frontend_frame(&mut req, b'D', b"Ss1\0");
    let mut p_s2 = BytesMut::new();
    p_s2.extend_from_slice(b"s2\0SET search_path = public\0");
    p_s2.put_i16(0);
    push_frontend_frame(&mut req, b'P', &p_s2);
    push_frontend_frame(&mut req, b'D', b"Ss2\0");
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();

    assert_eq!(read_backend_frame(&mut client).await.0, b'1');
    let (t_tag, t_body) = read_backend_frame(&mut client).await;
    assert_eq!(t_tag, b't');
    assert_eq!(i16::from_be_bytes([t_body[0], t_body[1]]), 1);
    assert_eq!(
        u32::from_be_bytes([t_body[2], t_body[3], t_body[4], t_body[5]]),
        INT4_OID
    );
    let (rd_tag, rd_body) = read_backend_frame(&mut client).await;
    assert_eq!(rd_tag, b'T');
    assert_eq!(
        parse_row_description(&rd_body),
        vec![
            ("id".to_string(), INT4_OID, 4, -1, 0),
            ("code".to_string(), VARCHAR_OID, -1, 36, 0),
        ]
    );
    assert_eq!(read_backend_frame(&mut client).await.0, b'1');
    assert_eq!(read_backend_frame(&mut client).await.0, b't');
    assert_eq!(read_backend_frame(&mut client).await.0, b'n');
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    push_frontend_frame(&mut req, b'P', &p_s1);
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();
    let (err_tag, err_body) = read_backend_frame(&mut client).await;
    assert_eq!(err_tag, b'E');
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C42P05\0"));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    let mut p_s3 = BytesMut::new();
    p_s3.extend_from_slice(b"s3\0SELECT 1\0");
    p_s3.put_i16(0);
    push_frontend_frame(&mut req, b'P', &p_s3);
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();
    let (err_tag, err_body) = read_backend_frame(&mut client).await;
    assert_eq!(err_tag, b'E');
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C53200\0"));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    push_frontend_frame(&mut req, b'D', b"Smissing_stmt\0");
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();
    let (_, err_body) = read_backend_frame(&mut client).await;
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C26000\0"));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    push_frontend_frame(&mut req, b'D', b"Pmissing_portal\0");
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();
    let (_, err_body) = read_backend_frame(&mut client).await;
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C34000\0"));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    let mut b_p1 = BytesMut::new();
    b_p1.extend_from_slice(b"p1\0s1\0");
    b_p1.put_i16(0);
    b_p1.put_i16(0);
    b_p1.put_i16(0);
    push_frontend_frame(&mut req, b'B', &b_p1);
    push_frontend_frame(&mut req, b'B', &b_p1);
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();
    assert_eq!(read_backend_frame(&mut client).await.0, b'2');
    let (_, err_body) = read_backend_frame(&mut client).await;
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C42P03\0"));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    let mut bad_pfmt = BytesMut::new();
    bad_pfmt.extend_from_slice(b"\0s1\0");
    bad_pfmt.put_i16(2);
    bad_pfmt.put_i16(0);
    bad_pfmt.put_i16(1);
    bad_pfmt.put_i16(1);
    bad_pfmt.put_i32(-1);
    bad_pfmt.put_i16(0);
    push_frontend_frame(&mut req, b'B', &bad_pfmt);
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();
    let (_, err_body) = read_backend_frame(&mut client).await;
    let err_str = std::str::from_utf8(&err_body).unwrap();
    assert!(err_str.contains("SERROR\0"));
    assert!(err_str.contains("C08P01\0"));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    let mut p_unnamed = BytesMut::new();
    p_unnamed.extend_from_slice(b"\0SELECT PORTAL_CANCEL\0");
    p_unnamed.put_i16(0);
    push_frontend_frame(&mut req, b'P', &p_unnamed);
    let mut b_unnamed = BytesMut::new();
    b_unnamed.extend_from_slice(b"\0\0");
    b_unnamed.put_i16(0);
    b_unnamed.put_i16(0);
    b_unnamed.put_i16(0);
    push_frontend_frame(&mut req, b'B', &b_unnamed);
    let mut e_one = BytesMut::new();
    e_one.extend_from_slice(b"\0");
    e_one.put_i32(1);
    push_frontend_frame(&mut req, b'E', &e_one);
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();
    assert_eq!(read_backend_frame(&mut client).await.0, b'1');
    assert_eq!(read_backend_frame(&mut client).await.0, b'2');
    assert_eq!(read_backend_frame(&mut client).await.0, b'D');
    assert_eq!(read_backend_frame(&mut client).await.0, b's');
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));
    assert!(!cancel_flag.load(Ordering::SeqCst));

    req.clear();
    push_frontend_frame(&mut req, b'B', &b_unnamed);
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();
    assert_eq!(read_backend_frame(&mut client).await.0, b'2');
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));
    assert!(cancel_flag.load(Ordering::SeqCst));

    req.clear();
    push_frontend_frame(&mut req, b'Q', b"SELECT 1\0");
    push_frontend_frame(&mut req, b'D', b"S\0");
    push_frontend_frame(&mut req, b'S', &[]);
    client.write_all(&req).await.unwrap();
    assert_eq!(read_backend_frame(&mut client).await.0, b'T');
    for _ in 0..4 {
        assert_eq!(read_backend_frame(&mut client).await.0, b'D');
    }
    assert_eq!(read_backend_frame(&mut client).await.0, b'C');
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));
    let (_, err_body) = read_backend_frame(&mut client).await;
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C26000\0"));
    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));

    req.clear();
    push_frontend_frame(&mut req, b'p', b"unexpected\0");
    client.write_all(&req).await.unwrap();
    let (fatal_tag, fatal_body) = read_backend_frame(&mut client).await;
    assert_eq!(fatal_tag, b'E');
    let fatal_str = std::str::from_utf8(&fatal_body).unwrap();
    assert!(fatal_str.contains("SFATAL\0"));
    assert!(fatal_str.contains("C08P01\0"));
    assert!(server_task.await.unwrap().is_err());
}

#[tokio::test]
async fn duplex_startup_gssenc_require_tls_post_tls_ssl_pre_auth_and_scram_oracle() {
    let catalog: Arc<dyn CatalogProvider> = Arc::new(DefaultCatalogProvider::new());
    let executor: Arc<dyn QueryExecutor> = Arc::new(MockExecutor::new());

    let trust_svc = PgWireServer::build_service(
        PgWireConfig::default(),
        Arc::new(TrustAuthProvider),
        Arc::clone(&catalog),
        Arc::clone(&executor),
    )
    .unwrap();
    let (mut client, server_io) = tokio::io::duplex(8192);
    let task = tokio::spawn(async move { trust_svc.handle_stream(server_io).await });
    let mut gss = BytesMut::new();
    gss.put_i32(8);
    gss.put_i32(GSSENC_REQUEST_CODE);
    client.write_all(&gss).await.unwrap();
    let mut reply = [0u8; 1];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"N");
    client
        .write_all(&build_startup_frame("alice", "db"))
        .await
        .unwrap();
    loop {
        if read_backend_frame(&mut client).await.0 == b'Z' {
            break;
        }
    }
    let mut term = BytesMut::new();
    push_frontend_frame(&mut term, b'X', &[]);
    client.write_all(&term).await.unwrap();
    task.await.unwrap().unwrap();

    let req_tls_svc = PgWireServer::build_service(
        PgWireConfig {
            tls: None,
            require_tls: true,
            ..PgWireConfig::default()
        },
        Arc::new(TrustAuthProvider),
        Arc::clone(&catalog),
        Arc::clone(&executor),
    )
    .unwrap();
    let (mut client, server_io) = tokio::io::duplex(8192);
    let task = tokio::spawn(async move { req_tls_svc.handle_stream(server_io).await });
    let mut ssl = BytesMut::new();
    ssl.put_i32(8);
    ssl.put_i32(SSL_REQUEST_CODE);
    client.write_all(&ssl).await.unwrap();
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"N");
    client
        .write_all(&build_startup_frame("alice", "db"))
        .await
        .unwrap();
    let (err_tag, err_body) = read_backend_frame(&mut client).await;
    assert_eq!(err_tag, b'E');
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C28000\0"));
    assert!(task.await.unwrap().is_err());

    let post_tls_svc = PgWireServer::build_service(
        PgWireConfig::default(),
        Arc::new(TrustAuthProvider),
        Arc::clone(&catalog),
        Arc::clone(&executor),
    )
    .unwrap();
    let (mut client, server_io) = tokio::io::duplex(8192);
    let task = tokio::spawn(async move { post_tls_svc.handle_tls_stream(server_io).await });
    client.write_all(&ssl).await.unwrap();
    let (err_tag, err_body) = read_backend_frame(&mut client).await;
    assert_eq!(err_tag, b'E');
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C08P01\0"));
    assert!(task.await.unwrap().is_err());

    let mut clear_users = HashMap::new();
    clear_users.insert("bob".to_string(), "pw".to_string());
    let clear_svc = PgWireServer::build_service(
        PgWireConfig::default(),
        Arc::new(StaticAuthProvider::cleartext(clear_users)),
        Arc::clone(&catalog),
        Arc::clone(&executor),
    )
    .unwrap();
    for pre_auth_frame in [
        (b'Q', b"SELECT 1\0".as_slice()),
        (b'P', b"\0SELECT 1\0\0\0".as_slice()),
    ] {
        let (mut client, server_io) = tokio::io::duplex(8192);
        let svc_c = clear_svc.clone();
        let task = tokio::spawn(async move { svc_c.handle_stream(server_io).await });
        client
            .write_all(&build_startup_frame("bob", "db"))
            .await
            .unwrap();
        let (auth_tag, auth_body) = read_backend_frame(&mut client).await;
        assert_eq!(auth_tag, b'R');
        assert_eq!(
            i32::from_be_bytes([auth_body[0], auth_body[1], auth_body[2], auth_body[3]]),
            3
        );
        let mut bad_msg = BytesMut::new();
        push_frontend_frame(&mut bad_msg, pre_auth_frame.0, pre_auth_frame.1);
        client.write_all(&bad_msg).await.unwrap();
        let (err_tag, err_body) = read_backend_frame(&mut client).await;
        assert_eq!(err_tag, b'E');
        assert!(std::str::from_utf8(&err_body).unwrap().contains("C08P01\0"));
        assert!(task.await.unwrap().is_err());
    }

    let scram_auth: Arc<dyn AuthProvider> = Arc::new(
        StaticAuthProvider::scram_from_passwords(
            [("alice", "real-pass")],
            DEFAULT_SCRAM_ITERATIONS,
        )
        .unwrap(),
    );
    let scram_svc =
        PgWireServer::build_service(PgWireConfig::default(), scram_auth, catalog, executor)
            .unwrap();
    let (mut client, server_io) = tokio::io::duplex(8192);
    let scram_first = scram_svc.clone();
    let task = tokio::spawn(async move { scram_first.handle_stream(server_io).await });
    client
        .write_all(&build_startup_frame("nonexistent_user", "db"))
        .await
        .unwrap();
    let (sasl_tag, sasl_body) = read_backend_frame(&mut client).await;
    assert_eq!(sasl_tag, b'R');
    assert_eq!(
        i32::from_be_bytes([sasl_body[0], sasl_body[1], sasl_body[2], sasl_body[3]]),
        10
    );

    let client_first = b"n,,n=nonexistent_user,r=clientnonce123";
    let mut sasl_init = BytesMut::new();
    sasl_init.extend_from_slice(b"SCRAM-SHA-256\0");
    sasl_init.put_i32(client_first.len() as i32);
    sasl_init.extend_from_slice(client_first);
    let mut init_frame = BytesMut::new();
    push_frontend_frame(&mut init_frame, b'p', &sasl_init);
    client.write_all(&init_frame).await.unwrap();

    let (cont_tag, cont_body) = read_backend_frame(&mut client).await;
    assert_eq!(cont_tag, b'R');
    assert_eq!(
        i32::from_be_bytes([cont_body[0], cont_body[1], cont_body[2], cont_body[3]]),
        11,
        "unknown SCRAM user must still receive AuthenticationSASLContinue"
    );
    let server_first = std::str::from_utf8(&cont_body[4..]).unwrap();
    let combined_nonce = server_first
        .split(',')
        .find_map(|p| p.strip_prefix("r="))
        .unwrap();
    let client_final =
        format!("c=biws,r={combined_nonce},p=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
    let mut final_frame = BytesMut::new();
    push_frontend_frame(&mut final_frame, b'p', client_final.as_bytes());
    client.write_all(&final_frame).await.unwrap();

    let (err_tag, err_body) = read_backend_frame(&mut client).await;
    assert_eq!(err_tag, b'E');
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C28P01\0"));
    assert!(task.await.unwrap().is_err());

    let mut malformed_scram_errors = Vec::new();
    for probe_user in ["alice", "nonexistent_user"] {
        let (mut client, server_io) = tokio::io::duplex(8192);
        let svc_probe = scram_svc.clone();
        let task = tokio::spawn(async move { svc_probe.handle_stream(server_io).await });
        client
            .write_all(&build_startup_frame(probe_user, "db"))
            .await
            .unwrap();
        assert_eq!(read_backend_frame(&mut client).await.0, b'R');

        let client_first = format!("n,,n={probe_user},r=clientnonce123");
        let mut sasl_init = BytesMut::new();
        sasl_init.extend_from_slice(b"SCRAM-SHA-256\0");
        sasl_init.put_i32(client_first.len() as i32);
        sasl_init.extend_from_slice(client_first.as_bytes());
        let mut init_frame = BytesMut::new();
        push_frontend_frame(&mut init_frame, b'p', &sasl_init);
        client.write_all(&init_frame).await.unwrap();

        let (cont_tag, cont_body) = read_backend_frame(&mut client).await;
        assert_eq!(cont_tag, b'R');
        assert_eq!(
            i32::from_be_bytes([cont_body[0], cont_body[1], cont_body[2], cont_body[3]]),
            11
        );

        let wrong_nonce_final =
            b"c=biws,r=wrongnonce,p=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
        let mut final_frame = BytesMut::new();
        push_frontend_frame(&mut final_frame, b'p', wrong_nonce_final);
        client.write_all(&final_frame).await.unwrap();

        let (tag, body) = read_backend_frame(&mut client).await;
        assert_eq!(tag, b'E');
        assert!(std::str::from_utf8(&body).unwrap().contains("C28P01\0"));
        malformed_scram_errors.push(body);
        assert!(task.await.unwrap().is_err());
    }
    assert_eq!(
        malformed_scram_errors[0], malformed_scram_errors[1],
        "SCRAM malformed client-final ErrorResponse must be byte-identical for existing and missing users"
    );
}

#[tokio::test]
async fn duplex_extended_parse_error_flushes_immediately_prior_to_sync() {
    let executor = Arc::new(MockExecutor::new());
    let catalog: Arc<dyn CatalogProvider> = Arc::new(DefaultCatalogProvider::new());
    let info = SessionInfo {
        user: "tester".to_string(),
        database: "testdb".to_string(),
        params: vec![],
        backend_pid: 11,
        is_tls: false,
        peer_addr: None,
    };
    let cancel_slot = Arc::new(ActiveCancelSlot::new());
    let mut session = PgWireSession::new(info, catalog, executor, 1024 * 1024, cancel_slot);

    let (mut client, mut server_io) = tokio::io::duplex(8192);
    let server_task = tokio::spawn(async move {
        session.run(&mut server_io).await.unwrap();
    });

    let mut req = BytesMut::new();
    let mut bad_parse = BytesMut::new();
    bad_parse.extend_from_slice(b"\0FAIL_PARSE\0");
    bad_parse.put_i16(0);
    push_frontend_frame(&mut req, b'P', &bad_parse);
    push_frontend_frame(&mut req, b'H', &[]);
    client.write_all(&req).await.unwrap();

    let (err_tag, err_body) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        read_backend_frame(&mut client),
    )
    .await
    .expect("ErrorResponse must flush immediately on Parse failure + Flush prior to Sync");
    assert_eq!(err_tag, b'E');
    assert!(std::str::from_utf8(&err_body).unwrap().contains("C42601\0"));

    req.clear();
    push_frontend_frame(&mut req, b'D', b"S\0");
    push_frontend_frame(&mut req, b'H', &[]);
    push_frontend_frame(&mut req, b'S', &[]);
    push_frontend_frame(&mut req, b'X', &[]);
    client.write_all(&req).await.unwrap();

    assert_eq!(read_backend_frame(&mut client).await, (b'Z', vec![b'I']));
    server_task.await.unwrap();
}
