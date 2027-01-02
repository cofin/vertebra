//! Pure-Rust integration tests for Arrow Flight (`ch08:t01`) and Flight SQL (`ch08:t02`).
//!
//! Non-socket in-process tests run hermetically everywhere; loopback TCP tests are prefixed
//! with `loopback_` so sandboxed runners can filter them with `--skip loopback_`.

#![cfg(feature = "flight")]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use _wire::flight::{
    AllowAnonymousFlightAuth, FlightAuthProvider, FlightBackend, FlightError, FlightPrincipal,
    FlightServer, FlightServerConfig, FlightSqlService, GetTablesFilter, HandshakeOutput,
    JwksFlightAuth, PreparedStatementInfo, PreparedStatementRegistry, VertebraFlightService,
    VertebraFlightSqlAdapter, build_flight_info_for_schema,
};
use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError as ArrowFlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::sql::metadata::{
    GetCatalogsBuilder, GetDbSchemasBuilder, GetTableTypesBuilder, GetTablesBuilder, SqlInfoData,
    SqlInfoDataBuilder,
};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, Any, CommandGetCatalogs, CommandGetDbSchemas,
    CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables, CommandPreparedStatementQuery,
    CommandStatementQuery, ProstMessageExt, SqlInfo,
};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, IpcMessage, PutResult, Result as FlightActionResult,
    SchemaAsIpc, SchemaResult, Ticket,
};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use prost::Message;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, PKCS_ECDSA_P256_SHA256, SanType,
};
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::{mpsc, watch};
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Request};
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, TransportError, VecArrowStreamSource,
};
use vertebra_http::config::TlsConfig;
use vertebra_http::jwks::{JwksConfig, JwksVerifier};
use vertebra_http::tls::{ClientAuthMode, ClientIdentity, MtlsConfig, TlsAcceptor};

fn sample_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]))
}

fn sample_batch(ids: &[i64], labels: &[Option<&str>]) -> RecordBatch {
    RecordBatch::try_new(
        sample_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(labels.to_vec())),
        ],
    )
    .expect("sample batch")
}

fn encode_schema(schema: &Schema) -> Bytes {
    let options = IpcWriteOptions::default();
    let msg: IpcMessage = SchemaAsIpc::new(schema, &options)
        .try_into()
        .expect("encode schema");
    msg.0
}

fn es256_jwks(kid: &str) -> (EncodingKey, String) {
    let kp = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).expect("ec key");
    let pkcs8 = kp.serialize_der();
    let raw = kp.public_key_raw();
    let pt = &raw[raw.len() - 65..];
    let jwks = json!({
        "keys": [{
            "kty": "EC",
            "crv": "P-256",
            "alg": "ES256",
            "use": "sig",
            "kid": kid,
            "x": URL_SAFE_NO_PAD.encode(&pt[1..33]),
            "y": URL_SAFE_NO_PAD.encode(&pt[33..65]),
        }]
    })
    .to_string();
    (EncodingKey::from_ec_der(&pkcs8), jwks)
}

fn sign_token(enc: &EncodingKey, kid: &str, sub: &str, exp_offset_secs: i64) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64;
    let mut hdr = Header::new(Algorithm::ES256);
    hdr.kid = Some(kid.to_owned());
    encode(
        &hdr,
        &json!({
            "sub": sub,
            "exp": (now + exp_offset_secs).max(0),
        }),
        enc,
    )
    .expect("sign token")
}

struct MtlsFixture {
    _dir: TempDir,
    ca_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
    server_acceptor: TlsAcceptor,
}

fn build_mtls_fixture(require_client_cert: bool) -> MtlsFixture {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let dir = tempfile::tempdir().expect("tempdir");

    let ca_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).expect("ca key");
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(DnType::CommonName, "Vertebra Test CA");
    ca_params.distinguished_name = ca_dn;
    let ca_cert = ca_params.self_signed(&ca_key).expect("ca cert");
    let ca_issuer = Issuer::from_params(&ca_params, &ca_key);

    let srv_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).expect("srv key");
    let mut srv_params = CertificateParams::new(vec!["localhost".to_owned()]).expect("srv params");
    srv_params
        .subject_alt_names
        .push(SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    srv_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let srv_cert = srv_params
        .signed_by(&srv_key, &ca_issuer)
        .expect("srv cert");

    let cli_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).expect("cli key");
    let mut cli_params = CertificateParams::default();
    let mut cli_dn = DistinguishedName::new();
    cli_dn.push(DnType::CommonName, "flight-mtls-client");
    cli_params.distinguished_name = cli_dn;
    cli_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let cli_cert = cli_params
        .signed_by(&cli_key, &ca_issuer)
        .expect("cli cert");

    let ca_path = dir.path().join("ca.pem");
    let srv_cert_path = dir.path().join("server.crt");
    let srv_key_path = dir.path().join("server.key");
    std::fs::write(&ca_path, ca_cert.pem()).expect("write ca");
    std::fs::write(&srv_cert_path, srv_cert.pem()).expect("write srv cert");
    std::fs::write(&srv_key_path, srv_key.serialize_pem()).expect("write srv key");

    let tls_cfg = TlsConfig {
        cert_path: srv_cert_path,
        key_path: srv_key_path,
        mtls: if require_client_cert {
            MtlsConfig {
                mode: ClientAuthMode::Required,
                client_ca_path: Some(ca_path),
            }
        } else {
            MtlsConfig::default()
        },
        ..TlsConfig::default()
    };
    let server_acceptor = TlsAcceptor::from_config_with_alpn(&tls_cfg, vec![b"h2".to_vec()])
        .expect("build h2 TlsAcceptor");

    MtlsFixture {
        _dir: dir,
        ca_pem: ca_cert.pem(),
        client_cert_pem: cli_cert.pem(),
        client_key_pem: cli_key.serialize_pem(),
        server_acceptor,
    }
}

struct RecordingCancelHandle {
    calls: Arc<AtomicUsize>,
}

impl CancelHandle for RecordingCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

struct SlowCancellableStream {
    schema: SchemaRef,
    emitted: usize,
    total: usize,
    cancel: Arc<dyn CancelHandle>,
}

impl ArrowStreamSource for SlowCancellableStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        if self.emitted >= self.total {
            return Poll::Ready(None);
        }
        if self.emitted < 2 {
            let idx = self.emitted as i64;
            self.emitted += 1;
            return Poll::Ready(Some(Ok(sample_batch(&[idx], &[Some("row")]))));
        }
        // Park forever after initial batches so client disconnect must trigger cancellation.
        let _waker = cx.waker();
        Poll::Pending
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        Some(Arc::clone(&self.cancel))
    }
}

struct TestFlightBackend {
    handshake_token: Option<String>,
    stored_batches: Mutex<Vec<RecordBatch>>,
    last_principal: Mutex<Option<FlightPrincipal>>,
    cancel_calls: Arc<AtomicUsize>,
}

impl TestFlightBackend {
    fn new(handshake_token: Option<String>) -> Self {
        Self {
            handshake_token,
            stored_batches: Mutex::new(Vec::new()),
            last_principal: Mutex::new(None),
            cancel_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl FlightBackend for TestFlightBackend {
    fn handshake<'a>(
        &'a self,
        _metadata: &'a tonic::metadata::MetadataMap,
        _peer_identity: Option<&'a ClientIdentity>,
        mut requests: mpsc::Receiver<Result<HandshakeRequest, FlightError>>,
    ) -> BoxFuture<'a, Result<HandshakeOutput, FlightError>> {
        let token = self.handshake_token.clone();
        Box::pin(async move {
            let req = match requests.recv().await {
                Some(Ok(r)) => r,
                Some(Err(e)) => return Err(e),
                None => HandshakeRequest::default(),
            };
            let mut metadata = tonic::metadata::MetadataMap::new();
            if let Some(tok) = token {
                metadata.insert(
                    "authorization",
                    MetadataValue::try_from(format!("Bearer {tok}")).unwrap(),
                );
            }
            Ok(HandshakeOutput {
                responses: vec![HandshakeResponse {
                    protocol_version: req.protocol_version,
                    payload: Bytes::from_static(b"handshake-ok"),
                }],
                metadata,
            })
        })
    }

    fn list_flights<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        _criteria: Criteria,
    ) -> BoxFuture<'a, Result<Vec<FlightInfo>, FlightError>> {
        *self.last_principal.lock().unwrap() = Some(principal.clone());
        Box::pin(async move {
            let info = build_flight_info_for_schema(
                FlightDescriptor::new_path(vec!["analytics".to_owned(), "events".to_owned()]),
                sample_schema().as_ref(),
                Bytes::from_static(b"events"),
            )?;
            Ok(vec![info])
        })
    }

    fn get_flight_info<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        descriptor: FlightDescriptor,
    ) -> BoxFuture<'a, Result<FlightInfo, FlightError>> {
        *self.last_principal.lock().unwrap() = Some(principal.clone());
        Box::pin(async move {
            let ticket = if !descriptor.cmd.is_empty() {
                descriptor.cmd.clone()
            } else {
                Bytes::from(descriptor.path.join("/").into_bytes())
            };
            Ok(build_flight_info_for_schema(
                descriptor,
                sample_schema().as_ref(),
                ticket,
            )?)
        })
    }

    fn get_schema<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        _descriptor: FlightDescriptor,
    ) -> BoxFuture<'a, Result<SchemaResult, FlightError>> {
        *self.last_principal.lock().unwrap() = Some(principal.clone());
        Box::pin(async move {
            Ok(SchemaResult {
                schema: encode_schema(sample_schema().as_ref()),
            })
        })
    }

    fn do_get<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        ticket: Ticket,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        *self.last_principal.lock().unwrap() = Some(principal.clone());
        let cancel_calls = Arc::clone(&self.cancel_calls);
        Box::pin(async move {
            if ticket.ticket.as_ref() == b"slow-cancel" {
                let cancel: Arc<dyn CancelHandle> = Arc::new(RecordingCancelHandle {
                    calls: cancel_calls,
                });
                return Ok(Box::new(SlowCancellableStream {
                    schema: sample_schema(),
                    emitted: 0,
                    total: 100,
                    cancel,
                }) as Box<dyn ArrowStreamSource>);
            }
            let b1 = sample_batch(&[1, 2], &[Some("alpha"), None]);
            let b2 = sample_batch(&[3], &[Some("gamma")]);
            Ok(
                Box::new(VecArrowStreamSource::new(sample_schema(), vec![b1, b2]))
                    as Box<dyn ArrowStreamSource>,
            )
        })
    }

    fn do_put<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        _descriptor: Option<FlightDescriptor>,
        _schema: SchemaRef,
        mut batches: mpsc::Receiver<Result<RecordBatch, FlightError>>,
    ) -> BoxFuture<'a, Result<Vec<PutResult>, FlightError>> {
        *self.last_principal.lock().unwrap() = Some(principal.clone());
        Box::pin(async move {
            let mut total_rows = 0usize;
            while let Some(item) = batches.recv().await {
                let batch = item?;
                total_rows += batch.num_rows();
                self.stored_batches.lock().unwrap().push(batch);
            }
            Ok(vec![PutResult {
                app_metadata: Bytes::from(format!("rows={total_rows}")),
            }])
        })
    }

    fn do_exchange<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        mut inbound: mpsc::Receiver<Result<FlightData, FlightError>>,
    ) -> BoxFuture<'a, Result<mpsc::Receiver<Result<FlightData, FlightError>>, FlightError>> {
        *self.last_principal.lock().unwrap() = Some(principal.clone());
        Box::pin(async move {
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                while let Some(item) = inbound.recv().await {
                    match item {
                        Ok(mut fd) => {
                            let mut meta = b"echo:".to_vec();
                            meta.extend_from_slice(&fd.app_metadata);
                            fd.app_metadata = Bytes::from(meta);
                            if tx.send(Ok(fd)).await.is_err() {
                                break;
                            }
                        }
                        Err(err) => {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                    }
                }
            });
            Ok(rx)
        })
    }

    fn list_actions<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
    ) -> BoxFuture<'a, Result<Vec<ActionType>, FlightError>> {
        *self.last_principal.lock().unwrap() = Some(principal.clone());
        Box::pin(async move {
            Ok(vec![ActionType {
                r#type: "ping".to_owned(),
                description: "Echo payload back".to_owned(),
            }])
        })
    }

    fn do_action<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        action: Action,
    ) -> BoxFuture<'a, Result<Vec<FlightActionResult>, FlightError>> {
        *self.last_principal.lock().unwrap() = Some(principal.clone());
        Box::pin(async move {
            if action.r#type != "ping" {
                return Err(FlightError::InvalidArgument(format!(
                    "unknown action `{}`",
                    action.r#type
                )));
            }
            let mut body = b"pong:".to_vec();
            body.extend_from_slice(&action.body);
            Ok(vec![FlightActionResult {
                body: Bytes::from(body),
            }])
        })
    }
}

struct TestFlightSqlBackend;

impl FlightSqlService for TestFlightSqlBackend {
    fn execute_statement_info<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        query: &'a str,
    ) -> BoxFuture<'a, Result<FlightInfo, FlightError>> {
        let query = query.to_owned();
        Box::pin(async move {
            Ok(build_flight_info_for_schema(
                FlightDescriptor::default(),
                sample_schema().as_ref(),
                Bytes::from(query.into_bytes()),
            )?)
        })
    }

    fn execute_statement_stream<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        ticket: &'a [u8],
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let sql = String::from_utf8_lossy(ticket).into_owned();
        Box::pin(async move {
            let batch = sample_batch(&[10, 20], &[Some(sql.as_str()), Some("ok")]);
            Ok(
                Box::new(VecArrowStreamSource::new(sample_schema(), vec![batch]))
                    as Box<dyn ArrowStreamSource>,
            )
        })
    }

    fn create_prepared_statement<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _query: &'a str,
    ) -> BoxFuture<'a, Result<PreparedStatementInfo, FlightError>> {
        Box::pin(async move {
            let param_schema = Arc::new(Schema::new(vec![Field::new(
                "multiplier",
                DataType::Int64,
                false,
            )]));
            Ok(PreparedStatementInfo {
                dataset_schema: Some(sample_schema()),
                parameter_schema: Some(param_schema),
            })
        })
    }

    fn execute_prepared_info<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _handle: &'a [u8],
        _query: &'a str,
        _params: Option<&'a RecordBatch>,
    ) -> BoxFuture<'a, Result<FlightInfo, FlightError>> {
        Box::pin(async move {
            Ok(build_flight_info_for_schema(
                FlightDescriptor::default(),
                sample_schema().as_ref(),
                Bytes::new(),
            )?)
        })
    }

    fn execute_prepared_stream<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _handle: &'a [u8],
        query: &'a str,
        params: Option<&'a RecordBatch>,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let mult = params
            .and_then(|b| b.column(0).as_any().downcast_ref::<Int64Array>())
            .filter(|arr| !arr.is_empty())
            .map_or(1, |arr| arr.value(0));
        let sql = query.to_owned();
        Box::pin(async move {
            let batch = sample_batch(
                &[10 * mult, 20 * mult],
                &[Some(sql.as_str()), Some("bound")],
            );
            Ok(
                Box::new(VecArrowStreamSource::new(sample_schema(), vec![batch]))
                    as Box<dyn ArrowStreamSource>,
            )
        })
    }

    fn list_catalogs<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        Box::pin(async move {
            let mut b = GetCatalogsBuilder::new();
            b.append("analytics");
            b.append("system");
            let batch = b.build()?;
            let schema = batch.schema();
            Ok(Box::new(VecArrowStreamSource::new(schema, vec![batch]))
                as Box<dyn ArrowStreamSource>)
        })
    }

    fn list_db_schemas<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        catalog: Option<&'a str>,
        schema_filter: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let catalog = catalog.map(str::to_owned);
        let schema_filter = schema_filter.map(str::to_owned);
        Box::pin(async move {
            let mut b = GetDbSchemasBuilder::new(catalog, schema_filter);
            b.append("analytics", "public");
            b.append("analytics", "staging");
            b.append("system", "info");
            let batch = b.build()?;
            let schema = batch.schema();
            Ok(Box::new(VecArrowStreamSource::new(schema, vec![batch]))
                as Box<dyn ArrowStreamSource>)
        })
    }

    fn list_tables<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        filter: GetTablesFilter,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        Box::pin(async move {
            let mut b = GetTablesBuilder::new(
                filter.catalog,
                filter.db_schema_filter_pattern,
                filter.table_name_filter_pattern,
                filter.table_types,
                filter.include_schema,
            );
            b.append(
                "analytics",
                "public",
                "events",
                "TABLE",
                sample_schema().as_ref(),
            )?;
            b.append(
                "analytics",
                "public",
                "events_v",
                "VIEW",
                sample_schema().as_ref(),
            )?;
            let batch = b.build()?;
            let schema = batch.schema();
            Ok(Box::new(VecArrowStreamSource::new(schema, vec![batch]))
                as Box<dyn ArrowStreamSource>)
        })
    }

    fn list_table_types<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        Box::pin(async move {
            let mut b = GetTableTypesBuilder::new();
            b.append("TABLE");
            b.append("VIEW");
            let batch = b.build()?;
            let schema = batch.schema();
            Ok(Box::new(VecArrowStreamSource::new(schema, vec![batch]))
                as Box<dyn ArrowStreamSource>)
        })
    }

    fn sql_info<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _info_codes: &'a [u32],
    ) -> BoxFuture<'a, Result<SqlInfoData, FlightError>> {
        Box::pin(async move {
            let mut b = SqlInfoDataBuilder::new();
            b.append(SqlInfo::FlightSqlServerName, "Vertebra Test SQL");
            b.append(SqlInfo::FlightSqlServerVersion, "0.14.0");
            b.append(SqlInfo::FlightSqlServerReadOnly, false);
            Ok(b.build()?)
        })
    }
}

#[test]
fn flight_server_config_rejects_unencrypted_without_h2c() {
    let cfg = FlightServerConfig::default();
    let err = cfg.validate().unwrap_err();
    assert!(matches!(err, FlightError::InvalidConfig(_)));
}

#[tokio::test]
async fn inprocess_core_flight_rpcs_and_jwks_fail_closed() {
    let (enc, jwks_json) = es256_jwks("k-inproc");
    let verifier = Arc::new(
        JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(jwks_json),
            algorithms: vec!["ES256".to_owned()],
            ..JwksConfig::default()
        })
        .unwrap(),
    );
    let token = sign_token(&enc, "k-inproc", "alice", 300);
    let backend = Arc::new(TestFlightBackend::new(Some(token.clone())));
    let svc = VertebraFlightService::new(
        Arc::clone(&backend),
        Arc::new(JwksFlightAuth::new(verifier)),
    );

    // Missing Bearer fails closed with Unauthenticated.
    let err = svc
        .list_flights(Request::new(Criteria::default()))
        .await
        .err()
        .expect("missing token must fail");
    assert_eq!(err.code(), Code::Unauthenticated);

    // Valid Bearer succeeds across ListFlights, GetFlightInfo, GetSchema, DoGet, ListActions, DoAction.
    let auth_val = MetadataValue::try_from(format!("Bearer {token}")).unwrap();

    let mut list_req = Request::new(Criteria::default());
    list_req
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    let flights: Vec<FlightInfo> = svc
        .list_flights(list_req)
        .await
        .expect("list_flights")
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(flights.len(), 1);

    let mut info_req = Request::new(FlightDescriptor::new_path(vec!["analytics".to_owned()]));
    info_req
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    let info = svc.get_flight_info(info_req).await.unwrap().into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let mut schema_req = Request::new(FlightDescriptor::new_path(vec!["analytics".to_owned()]));
    schema_req
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    let schema_res = svc.get_schema(schema_req).await.unwrap().into_inner();
    let decoded_schema = Schema::try_from(IpcMessage(schema_res.schema)).unwrap();
    assert_eq!(decoded_schema.fields().len(), 2);

    let mut get_req = Request::new(ticket);
    get_req
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    let get_stream = svc.do_get(get_req).await.unwrap().into_inner();
    let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
        get_stream.map(|r| r.map_err(|s| ArrowFlightError::Tonic(Box::new(s)))),
    )
    .try_collect()
    .await
    .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

    let mut actions_req = Request::new(Empty {});
    actions_req
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    let actions: Vec<ActionType> = svc
        .list_actions(actions_req)
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(actions[0].r#type, "ping");

    let mut do_act_req = Request::new(Action {
        r#type: "ping".to_owned(),
        body: Bytes::from_static(b"hello"),
    });
    do_act_req
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    let act_out: Vec<FlightActionResult> = svc
        .do_action(do_act_req)
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(act_out[0].body.as_ref(), b"pong:hello");

    // Early drop of DoGet stream propagates CancelHandle::cancel().
    let mut cancel_req = Request::new(Ticket::new(Bytes::from_static(b"slow-cancel")));
    cancel_req.metadata_mut().insert("authorization", auth_val);
    let mut slow_stream = svc.do_get(cancel_req).await.unwrap().into_inner();
    let _first = slow_stream.next().await.expect("schema").expect("ok");
    let _second = slow_stream.next().await.expect("batch0").expect("ok");
    drop(slow_stream);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(backend.cancel_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn inprocess_flight_sql_commands_and_prepared_statement_isolation() {
    let (enc, jwks_json) = es256_jwks("k-sql");
    let verifier = Arc::new(
        JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(jwks_json),
            algorithms: vec!["ES256".to_owned()],
            ..JwksConfig::default()
        })
        .unwrap(),
    );
    let alice_token = sign_token(&enc, "k-sql", "alice", 300);
    let bob_token = sign_token(&enc, "k-sql", "bob", 300);
    let registry = Arc::new(PreparedStatementRegistry::new(2, Duration::from_secs(60)));
    let adapter = VertebraFlightSqlAdapter::new(
        Arc::new(TestFlightSqlBackend),
        Arc::new(JwksFlightAuth::new(verifier)),
    )
    .with_prepared_registry(Arc::clone(&registry));

    fn with_token<T>(mut req: Request<T>, tok: &str) -> Request<T> {
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {tok}")).unwrap(),
        );
        req
    }

    // 1. CommandStatementQuery
    let stmt_cmd = CommandStatementQuery {
        query: "SELECT 10, 20".to_owned(),
        transaction_id: None,
    };
    let stmt_info = adapter
        .get_flight_info(with_token(
            Request::new(FlightDescriptor::new_cmd(stmt_cmd.as_any().encode_to_vec())),
            &alice_token,
        ))
        .await
        .unwrap()
        .into_inner();
    let stmt_ticket = stmt_info.endpoint[0].ticket.clone().unwrap();
    let stmt_stream = adapter
        .do_get(with_token(Request::new(stmt_ticket), &alice_token))
        .await
        .unwrap()
        .into_inner();
    let stmt_batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
        stmt_stream.map(|r| r.map_err(|s| ArrowFlightError::Tonic(Box::new(s)))),
    )
    .try_collect()
    .await
    .unwrap();
    assert_eq!(stmt_batches[0].num_rows(), 2);

    // 2. CommandPreparedStatementQuery: create as Alice, reject Bob hijack, close, reject reuse.
    let create_req = ActionCreatePreparedStatementRequest {
        query: "SELECT $1".to_owned(),
        transaction_id: None,
    };
    let create_action = Action {
        r#type: "CreatePreparedStatement".to_owned(),
        body: create_req.as_any().encode_to_vec().into(),
    };
    let create_res: Vec<FlightActionResult> = adapter
        .do_action(with_token(Request::new(create_action), &alice_token))
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    let any = Any::decode(&*create_res[0].body).unwrap();
    let created: ActionCreatePreparedStatementResult = any.unpack().unwrap().unwrap();
    let handle = created.prepared_statement_handle;

    // Bob cannot execute or close Alice's handle.
    let prep_cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: handle.clone(),
    };
    let hijack_err = adapter
        .get_flight_info(with_token(
            Request::new(FlightDescriptor::new_cmd(prep_cmd.as_any().encode_to_vec())),
            &bob_token,
        ))
        .await
        .unwrap_err();
    assert_eq!(hijack_err.code(), Code::PermissionDenied);

    let close_action = Action {
        r#type: "ClosePreparedStatement".to_owned(),
        body: ActionClosePreparedStatementRequest {
            prepared_statement_handle: handle.clone(),
        }
        .as_any()
        .encode_to_vec()
        .into(),
    };
    let hijack_close = adapter
        .do_action(with_token(Request::new(close_action.clone()), &bob_token))
        .await
        .err()
        .expect("bob cannot close alice handle");
    assert_eq!(hijack_close.code(), Code::PermissionDenied);

    // Alice executes and closes cleanly; post-close returns NotFound.
    let prep_info = adapter
        .get_flight_info(with_token(
            Request::new(FlightDescriptor::new_cmd(prep_cmd.as_any().encode_to_vec())),
            &alice_token,
        ))
        .await
        .unwrap()
        .into_inner();
    let prep_stream = adapter
        .do_get(with_token(
            Request::new(prep_info.endpoint[0].ticket.clone().unwrap()),
            &alice_token,
        ))
        .await
        .unwrap()
        .into_inner();
    let prep_batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
        prep_stream.map(|r| r.map_err(|s| ArrowFlightError::Tonic(Box::new(s)))),
    )
    .try_collect()
    .await
    .unwrap();
    assert_eq!(prep_batches[0].num_rows(), 2);

    let _ = adapter
        .do_action(with_token(Request::new(close_action), &alice_token))
        .await
        .unwrap();
    let after_close_err = adapter
        .get_flight_info(with_token(
            Request::new(FlightDescriptor::new_cmd(prep_cmd.as_any().encode_to_vec())),
            &alice_token,
        ))
        .await
        .unwrap_err();
    assert_eq!(after_close_err.code(), Code::NotFound);

    // 3-7. Metadata commands: Catalogs, DbSchemas, Tables (include_schema=true/false), TableTypes, SqlInfo
    for (label, cmd_bytes, expected_cols) in [
        (
            "catalogs",
            CommandGetCatalogs {}.as_any().encode_to_vec(),
            1usize,
        ),
        (
            "schemas",
            CommandGetDbSchemas {
                catalog: Some("analytics".to_owned()),
                db_schema_filter_pattern: None,
            }
            .as_any()
            .encode_to_vec(),
            2usize,
        ),
        (
            "tables_no_schema",
            CommandGetTables {
                catalog: Some("analytics".to_owned()),
                db_schema_filter_pattern: None,
                table_name_filter_pattern: None,
                table_types: vec!["TABLE".to_owned()],
                include_schema: false,
            }
            .as_any()
            .encode_to_vec(),
            4usize,
        ),
        (
            "tables_with_schema",
            CommandGetTables {
                catalog: Some("analytics".to_owned()),
                db_schema_filter_pattern: None,
                table_name_filter_pattern: None,
                table_types: vec![],
                include_schema: true,
            }
            .as_any()
            .encode_to_vec(),
            5usize,
        ),
        (
            "table_types",
            CommandGetTableTypes {}.as_any().encode_to_vec(),
            1usize,
        ),
        (
            "sql_info",
            CommandGetSqlInfo {
                info: vec![SqlInfo::FlightSqlServerName as u32],
            }
            .as_any()
            .encode_to_vec(),
            2usize,
        ),
    ] {
        let fi = adapter
            .get_flight_info(with_token(
                Request::new(FlightDescriptor::new_cmd(cmd_bytes)),
                &alice_token,
            ))
            .await
            .unwrap_or_else(|e| panic!("{label} get_flight_info failed: {e}"))
            .into_inner();
        let stream = adapter
            .do_get(with_token(
                Request::new(fi.endpoint[0].ticket.clone().unwrap()),
                &alice_token,
            ))
            .await
            .unwrap_or_else(|e| panic!("{label} do_get failed: {e}"))
            .into_inner();
        let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
            stream.map(|r| r.map_err(|s| ArrowFlightError::Tonic(Box::new(s)))),
        )
        .try_collect()
        .await
        .unwrap();
        assert_eq!(batches[0].num_columns(), expected_cols, "{label}");
        assert!(batches[0].num_rows() >= 1, "{label} must return rows");
    }
}

async fn connect_h2c(addr: SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .expect("connect h2c")
}

async fn connect_tls(addr: SocketAddr, fixture: &MtlsFixture, send_client_cert: bool) -> Channel {
    let mut tls = ClientTlsConfig::new()
        .domain_name("localhost")
        .ca_certificate(Certificate::from_pem(&fixture.ca_pem));
    if send_client_cert {
        tls = tls.identity(Identity::from_pem(
            &fixture.client_cert_pem,
            &fixture.client_key_pem,
        ));
    }
    Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(tls)
        .expect("client tls")
        .connect()
        .await
        .expect("connect tls")
}

#[tokio::test]
async fn loopback_core_flight_all_9_rpcs_over_h2c() {
    let backend = Arc::new(TestFlightBackend::new(Some("tok-h2c".to_owned())));
    let config = FlightServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        tls: None,
        enable_h2c: true,
        ..FlightServerConfig::default()
    };
    let server = FlightServer::bind_backend(
        config,
        Arc::clone(&backend),
        Arc::new(AllowAnonymousFlightAuth),
    )
    .expect("bind flight server");
    let addr = server.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move { server.serve(shutdown_rx).await });

    let channel = connect_h2c(addr).await;
    let mut client = FlightServiceClient::new(channel);

    // 1. Handshake
    let hs_resp = client
        .handshake(futures_util::stream::iter(vec![HandshakeRequest {
            protocol_version: 1,
            payload: Bytes::from_static(b"hi"),
        }]))
        .await
        .expect("handshake");
    assert_eq!(
        hs_resp
            .metadata()
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap(),
        "Bearer tok-h2c"
    );
    let hs_items: Vec<HandshakeResponse> = hs_resp.into_inner().try_collect().await.unwrap();
    assert_eq!(hs_items[0].payload.as_ref(), b"handshake-ok");

    // 2. ListFlights
    let flights: Vec<FlightInfo> = client
        .list_flights(Criteria::default())
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(flights.len(), 1);

    // 3. GetFlightInfo
    let info = client
        .get_flight_info(FlightDescriptor::new_path(vec![
            "analytics".to_owned(),
            "events".to_owned(),
        ]))
        .await
        .unwrap()
        .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    // 4. GetSchema
    let schema_res = client
        .get_schema(FlightDescriptor::new_path(vec!["analytics".to_owned()]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        Schema::try_from(IpcMessage(schema_res.schema))
            .unwrap()
            .fields()
            .len(),
        2
    );

    // 5. DoGet
    let get_stream = client.do_get(ticket).await.unwrap().into_inner();
    let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
        get_stream.map(|r| r.map_err(|s| ArrowFlightError::Tonic(Box::new(s)))),
    )
    .try_collect()
    .await
    .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

    // 6. DoPut
    let put_batch = sample_batch(&[100, 101], &[Some("put-a"), Some("put-b")]);
    let put_frames: Vec<FlightData> = FlightDataEncoderBuilder::new()
        .with_schema(sample_schema())
        .with_flight_descriptor(Some(FlightDescriptor::new_path(vec!["ingest".to_owned()])))
        .build(futures_util::stream::iter(vec![Ok(put_batch)]))
        .try_collect()
        .await
        .unwrap();
    let put_res: Vec<PutResult> = client
        .do_put(futures_util::stream::iter(put_frames))
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(put_res[0].app_metadata.as_ref(), b"rows=2");
    assert_eq!(backend.stored_batches.lock().unwrap().len(), 1);

    // 7. DoExchange
    let ex_in = vec![FlightData {
        app_metadata: Bytes::from_static(b"msg-1"),
        ..FlightData::default()
    }];
    let ex_out: Vec<FlightData> = client
        .do_exchange(futures_util::stream::iter(ex_in))
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(ex_out[0].app_metadata.as_ref(), b"echo:msg-1");

    // 8. ListActions
    let actions: Vec<ActionType> = client
        .list_actions(Empty {})
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(actions[0].r#type, "ping");

    // 9. DoAction
    let act_res: Vec<FlightActionResult> = client
        .do_action(Action {
            r#type: "ping".to_owned(),
            body: Bytes::from_static(b"xyz"),
        })
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(act_res[0].body.as_ref(), b"pong:xyz");

    let _ = shutdown_tx.send(true);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn loopback_core_flight_over_tls_h2_with_mtls_and_jwks_auth() {
    let fixture = build_mtls_fixture(true);
    let (enc, jwks_json) = es256_jwks("k-mtls");
    let verifier = Arc::new(
        JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(jwks_json),
            algorithms: vec!["ES256".to_owned()],
            ..JwksConfig::default()
        })
        .unwrap(),
    );
    let valid_token = sign_token(&enc, "k-mtls", "mtls-analyst", 300);
    let backend = Arc::new(TestFlightBackend::new(Some(valid_token.clone())));
    let config = FlightServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        tls: Some(fixture.server_acceptor.clone()),
        enable_h2c: false,
        ..FlightServerConfig::default()
    };
    let server = FlightServer::bind_backend(
        config,
        Arc::clone(&backend),
        Arc::new(JwksFlightAuth::new(verifier)),
    )
    .expect("bind TLS FlightServer");
    let addr = server.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move { server.serve(shutdown_rx).await });

    let channel = connect_tls(addr, &fixture, true).await;
    let mut client = FlightServiceClient::new(channel);

    // Unauthenticated Handshake MUST succeed (ServerConfig.jwks == None).
    let hs = client
        .handshake(futures_util::stream::iter(
            vec![HandshakeRequest::default()],
        ))
        .await
        .expect("unauthenticated handshake must succeed");
    assert!(hs.metadata().get("authorization").is_some());

    // Missing Bearer on ListFlights MUST return gRPC Status::unauthenticated (not HTTP 401 JSON).
    let unauth_err = client.list_flights(Criteria::default()).await.unwrap_err();
    assert_eq!(unauth_err.code(), Code::Unauthenticated);

    // Valid Bearer + mTLS certificate succeeds and propagates both JWT JSON claims and ClientIdentity.
    let mut req = Request::new(Criteria::default());
    req.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {valid_token}")).unwrap(),
    );
    let flights: Vec<FlightInfo> = client
        .list_flights(req)
        .await
        .expect("authorized list_flights")
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(flights.len(), 1);

    let principal = backend
        .last_principal
        .lock()
        .unwrap()
        .clone()
        .expect("recorded principal");
    assert_eq!(principal.subject.as_deref(), Some("mtls-analyst"));
    let claims: serde_json::Value =
        serde_json::from_str(principal.claims_json.as_deref().unwrap()).unwrap();
    assert_eq!(claims["sub"], "mtls-analyst");
    let mtls = principal.mtls_identity.expect("mTLS identity propagated");
    assert_eq!(mtls.subject_cn.as_deref(), Some("flight-mtls-client"));

    let _ = shutdown_tx.send(true);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn loopback_flight_sql_all_7_commands_h2c_and_tls() {
    let fixture = build_mtls_fixture(false);
    let (enc, jwks_json) = es256_jwks("k-sql-loop");
    let verifier = Arc::new(
        JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(jwks_json),
            algorithms: vec!["ES256".to_owned()],
            ..JwksConfig::default()
        })
        .unwrap(),
    );
    let token = sign_token(&enc, "k-sql-loop", "sql-user", 300);

    for use_tls in [false, true] {
        let auth: Arc<dyn FlightAuthProvider> =
            Arc::new(JwksFlightAuth::new(Arc::clone(&verifier)));
        let adapter = VertebraFlightSqlAdapter::new(Arc::new(TestFlightSqlBackend), auth);
        let config = FlightServerConfig {
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            tls: use_tls.then(|| fixture.server_acceptor.clone()),
            enable_h2c: !use_tls,
            ..FlightServerConfig::default()
        };
        let server = FlightServer::bind(config, adapter).expect("bind Flight SQL");
        let addr = server.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(async move { server.serve(shutdown_rx).await });

        let channel = if use_tls {
            connect_tls(addr, &fixture, false).await
        } else {
            connect_h2c(addr).await
        };
        let mut client = FlightSqlServiceClient::new(channel);

        // Unauthenticated fails closed.
        assert!(client.get_catalogs().await.is_err());

        client.set_token(token.clone());

        // 1. CommandStatementQuery
        let stmt_info = client
            .execute("SELECT * FROM events".to_owned(), None)
            .await
            .expect("execute");
        let stmt_batches: Vec<RecordBatch> = client
            .do_get(stmt_info.endpoint[0].ticket.clone().unwrap())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(stmt_batches[0].num_rows(), 2);

        // 2. CommandPreparedStatementQuery (prepare -> bind -> execute -> do_get -> close)
        let mut prepared = client
            .prepare("SELECT $1".to_owned(), None)
            .await
            .expect("prepare");
        let param_schema = Arc::new(Schema::new(vec![Field::new(
            "multiplier",
            DataType::Int64,
            false,
        )]));
        let param_batch =
            RecordBatch::try_new(param_schema, vec![Arc::new(Int64Array::from(vec![5]))]).unwrap();
        prepared.set_parameters(param_batch).unwrap();
        let prep_info = prepared.execute().await.expect("execute prepared");
        let prep_batches: Vec<RecordBatch> = client
            .do_get(prep_info.endpoint[0].ticket.clone().unwrap())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let ids = prep_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 50);
        assert_eq!(ids.value(1), 100);
        prepared.close().await.expect("close prepared");

        // 3. CommandGetCatalogs
        let cat_info = client.get_catalogs().await.unwrap();
        let cat_batches: Vec<RecordBatch> = client
            .do_get(cat_info.endpoint[0].ticket.clone().unwrap())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(cat_batches[0].num_rows(), 2);

        // 4. CommandGetDbSchemas
        let sch_info = client
            .get_db_schemas(CommandGetDbSchemas {
                catalog: Some("analytics".to_owned()),
                db_schema_filter_pattern: Some("pub%".to_owned()),
            })
            .await
            .unwrap();
        let sch_batches: Vec<RecordBatch> = client
            .do_get(sch_info.endpoint[0].ticket.clone().unwrap())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(sch_batches[0].num_rows(), 1);

        // 5. CommandGetTables (with and without schema)
        for include_schema in [false, true] {
            let tbl_info = client
                .get_tables(CommandGetTables {
                    catalog: Some("analytics".to_owned()),
                    db_schema_filter_pattern: None,
                    table_name_filter_pattern: None,
                    table_types: vec!["TABLE".to_owned()],
                    include_schema,
                })
                .await
                .unwrap();
            let tbl_batches: Vec<RecordBatch> = client
                .do_get(tbl_info.endpoint[0].ticket.clone().unwrap())
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert_eq!(
                tbl_batches[0].num_columns(),
                if include_schema { 5 } else { 4 }
            );
            assert_eq!(tbl_batches[0].num_rows(), 1);
        }

        // 6. CommandGetTableTypes
        let tt_info = client.get_table_types().await.unwrap();
        let tt_batches: Vec<RecordBatch> = client
            .do_get(tt_info.endpoint[0].ticket.clone().unwrap())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(tt_batches[0].num_rows(), 2);

        // 7. CommandGetSqlInfo
        let si_info = client
            .get_sql_info(vec![SqlInfo::FlightSqlServerName])
            .await
            .unwrap();
        let si_batches: Vec<RecordBatch> = client
            .do_get(si_info.endpoint[0].ticket.clone().unwrap())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(si_batches[0].num_rows(), 1);

        let _ = shutdown_tx.send(true);
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn loopback_do_get_client_disconnect_triggers_cancel_handle() {
    let backend = Arc::new(TestFlightBackend::new(None));
    let config = FlightServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        tls: None,
        enable_h2c: true,
        stream_buffer_batches: 2,
        ..FlightServerConfig::default()
    };
    let server = FlightServer::bind_backend(
        config,
        Arc::clone(&backend),
        Arc::new(AllowAnonymousFlightAuth),
    )
    .expect("bind flight server");
    let addr = server.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move { server.serve(shutdown_rx).await });

    let channel = connect_h2c(addr).await;
    let mut client = FlightServiceClient::new(channel);
    let mut stream = client
        .do_get(Ticket::new(Bytes::from_static(b"slow-cancel")))
        .await
        .expect("do_get")
        .into_inner();
    let _schema = stream.next().await.expect("schema").expect("ok");
    let _b0 = stream.next().await.expect("batch0").expect("ok");
    drop(stream);

    // Wait briefly for HTTP/2 RST_STREAM to reach server and drop DoGetStream.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while backend.cancel_calls.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(backend.cancel_calls.load(Ordering::SeqCst), 1);

    let _ = shutdown_tx.send(true);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn inprocess_flight_sql_enforces_pre_auth_on_list_actions_and_malformed_any() {
    let (_enc, jwks_json) = es256_jwks("k-preauth");
    let verifier = Arc::new(
        JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(jwks_json),
            algorithms: vec!["ES256".to_owned()],
            ..JwksConfig::default()
        })
        .unwrap(),
    );
    let adapter = VertebraFlightSqlAdapter::new(
        Arc::new(TestFlightSqlBackend),
        Arc::new(JwksFlightAuth::new(verifier)),
    );

    // Unauthenticated ListActions MUST fail with Unauthenticated (no bypass).
    let list_err = adapter
        .list_actions(Request::new(Empty {}))
        .await
        .err()
        .expect("unauthenticated list_actions must fail");
    assert_eq!(list_err.code(), Code::Unauthenticated);

    // Unauthenticated GetFlightInfo with corrupt protobuf MUST fail with Unauthenticated BEFORE Any::decode.
    let info_err = adapter
        .get_flight_info(Request::new(FlightDescriptor::new_cmd(
            b"\xff\xff\xff\xffcorrupt-protobuf".to_vec(),
        )))
        .await
        .unwrap_err();
    assert_eq!(info_err.code(), Code::Unauthenticated);

    // Unauthenticated DoGet with corrupt ticket MUST fail with Unauthenticated BEFORE Any::decode.
    let get_err = adapter
        .do_get(Request::new(Ticket::new(
            b"\xff\xff\xffbad-ticket".to_vec(),
        )))
        .await
        .err()
        .expect("unauthenticated do_get must fail");
    assert_eq!(get_err.code(), Code::Unauthenticated);

    // Unauthenticated DoAction with invalid payload MUST fail with Unauthenticated BEFORE unpack.
    let act_err = adapter
        .do_action(Request::new(Action {
            r#type: "CreatePreparedStatement".to_owned(),
            body: Bytes::from_static(b"\xff\xffinvalid"),
        }))
        .await
        .err()
        .expect("unauthenticated do_action must fail");
    assert_eq!(act_err.code(), Code::Unauthenticated);
}

#[tokio::test]
async fn inprocess_streaming_service_rejects_http1_non_post_and_non_grpc_content_type() {
    use http::{Method, Request as HttpRequest, StatusCode, Version, header};
    use http_body_util::Full;
    use vertebra_http::body::StreamingBody;

    let backend = Arc::new(TestFlightBackend::new(None));
    let svc = VertebraFlightService::new(backend, Arc::new(AllowAnonymousFlightAuth));
    let cfg = FlightServerConfig {
        enable_h2c: true,
        ..FlightServerConfig::default()
    };
    let streaming = FlightServer::build_streaming_service(&cfg, svc).expect("streaming svc");

    // HTTP/1.1 rejected with 426 Upgrade Required.
    let h1_req = HttpRequest::builder()
        .version(Version::HTTP_11)
        .method(Method::POST)
        .uri("/arrow.flight.protocol.FlightService/ListFlights")
        .header(header::CONTENT_TYPE, "application/grpc")
        .body(StreamingBody::Buffered(Full::new(Bytes::new())))
        .unwrap();
    let h1_resp = streaming.call(h1_req).await;
    assert_eq!(h1_resp.status(), StatusCode::UPGRADE_REQUIRED);

    // Non-POST rejected with 405 Method Not Allowed.
    let get_req = HttpRequest::builder()
        .version(Version::HTTP_2)
        .method(Method::GET)
        .uri("/arrow.flight.protocol.FlightService/ListFlights")
        .header(header::CONTENT_TYPE, "application/grpc")
        .body(StreamingBody::Buffered(Full::new(Bytes::new())))
        .unwrap();
    let get_resp = streaming.call(get_req).await;
    assert_eq!(get_resp.status(), StatusCode::METHOD_NOT_ALLOWED);

    // Non-gRPC Content-Type (and grpc-web) rejected with 415 Unsupported Media Type.
    for bad_ct in ["application/json", "application/grpc-web", "text/plain"] {
        let ct_req = HttpRequest::builder()
            .version(Version::HTTP_2)
            .method(Method::POST)
            .uri("/arrow.flight.protocol.FlightService/ListFlights")
            .header(header::CONTENT_TYPE, bad_ct)
            .body(StreamingBody::Buffered(Full::new(Bytes::new())))
            .unwrap();
        let ct_resp = streaming.call(ct_req).await;
        assert_eq!(
            ct_resp.status(),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "{bad_ct}"
        );
    }
}

#[tokio::test]
async fn inprocess_decoder_rejects_oversized_frames_decompression_bombs_and_none_flood() {
    use _wire::flight::{
        MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES, arrow_stream_to_flight_data, decode_flight_data_stream,
    };

    // 1. Consecutive MessageHeader::NONE frame flood fails closed after MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES.
    let none_fb = Bytes::from_static(&[8, 0, 0, 0, 4, 0, 4, 0, 4, 0, 0, 0]);
    let parsed_none = arrow_ipc::root_as_message(&none_fb).expect("valid NONE flatbuffer");
    assert_eq!(parsed_none.header_type(), arrow_ipc::MessageHeader::NONE);
    let flood: Vec<Result<FlightData, tonic::Status>> = (0..=MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES)
        .map(|_| {
            Ok(FlightData {
                data_header: none_fb.clone(),
                ..FlightData::default()
            })
        })
        .collect();
    let flood_err = decode_flight_data_stream(futures_util::stream::iter(flood), 2, 1024 * 1024)
        .await
        .unwrap_err();
    assert!(
        matches!(flood_err, FlightError::InvalidArgument(ref m) if m.contains("consecutive NONE")),
        "expected InvalidArgument for NONE flood, got {flood_err:?}"
    );

    // 2. ZSTD compression bomb rejected before decompression via declared uncompressed bounds.
    let bomb_schema = Arc::new(Schema::new(vec![Field::new("blob", DataType::Utf8, false)]));
    let big_str = "A".repeat(4096);
    let bomb_batch = RecordBatch::try_new(
        Arc::clone(&bomb_schema),
        vec![Arc::new(StringArray::from(vec![big_str.as_str(); 16]))],
    )
    .unwrap();
    let ipc_opts = IpcWriteOptions::default()
        .try_with_compression(Some(arrow_ipc::CompressionType::ZSTD))
        .unwrap();
    let frames: Vec<Result<FlightData, tonic::Status>> = FlightDataEncoderBuilder::new()
        .with_schema(Arc::clone(&bomb_schema))
        .with_options(ipc_opts)
        .build(futures_util::stream::iter(vec![Ok(bomb_batch)]))
        .map(|r| r.map_err(|e| tonic::Status::internal(e.to_string())))
        .collect()
        .await;
    // Encoded ZSTD payload is tiny (< 1024 bytes), while uncompressed size is ~64 KiB.
    let (_desc, _schema, mut rx) =
        decode_flight_data_stream(futures_util::stream::iter(frames), 2, 2048)
            .await
            .expect("schema message fits");
    let bomb_res = rx.recv().await.expect("bomb error item").unwrap_err();
    assert!(
        matches!(bomb_res, FlightError::ResourceExhausted(_)),
        "expected ResourceExhausted for ZSTD bomb, got {bomb_res:?}"
    );

    // 3. Outbound encoding ceiling cancels upstream and returns ResourceExhausted.
    let cancel_calls = Arc::new(AtomicUsize::new(0));
    let cancel: Arc<dyn CancelHandle> = Arc::new(RecordingCancelHandle {
        calls: Arc::clone(&cancel_calls),
    });
    let big_out = RecordBatch::try_new(
        Arc::clone(&bomb_schema),
        vec![Arc::new(StringArray::from(vec![big_str.as_str(); 4]))],
    )
    .unwrap();
    let src = Box::new(VecArrowStreamSource::new(bomb_schema, vec![big_out]).with_cancel(cancel));
    let mut out_stream = arrow_stream_to_flight_data(src, 2, 2048);
    let mut saw_resource_exhausted = false;
    while let Some(item) = out_stream.next().await {
        if let Err(status) = item
            && status.code() == Code::ResourceExhausted
        {
            saw_resource_exhausted = true;
            break;
        }
    }
    assert!(saw_resource_exhausted);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(cancel_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn owner_key_prevents_issuer_and_delimiter_collisions() {
    let p_a = FlightPrincipal {
        subject: Some("alice".to_owned()),
        claims_json: Some(r#"{"iss":"https://idp-a.example","sub":"alice"}"#.to_owned()),
        mtls_identity: None,
    };
    let p_b = FlightPrincipal {
        subject: Some("alice".to_owned()),
        claims_json: Some(r#"{"iss":"https://idp-b.example","sub":"alice"}"#.to_owned()),
        mtls_identity: None,
    };
    assert_ne!(p_a.owner_key(), p_b.owner_key());

    let p_injected = FlightPrincipal {
        subject: Some("alice|mtls:deadbeef".to_owned()),
        claims_json: None,
        mtls_identity: None,
    };
    let p_mtls = FlightPrincipal {
        subject: Some("alice".to_owned()),
        claims_json: None,
        mtls_identity: Some(ClientIdentity {
            subject_cn: Some("alice".to_owned()),
            subject_alt_names: Vec::new(),
            sha256_fingerprint: "deadbeef".to_owned(),
        }),
    };
    assert_ne!(p_injected.owner_key(), p_mtls.owner_key());
}

#[test]
fn prepared_statement_registry_concurrent_reservations_enforce_exact_caps() {
    let registry = Arc::new(
        PreparedStatementRegistry::new(12, Duration::from_secs(60)).with_max_per_principal(5),
    );
    let mut threads = Vec::new();
    for tid in 0..4 {
        let reg = Arc::clone(&registry);
        threads.push(std::thread::spawn(move || {
            let owner = format!("principal-{tid}");
            let mut created = 0usize;
            for idx in 0..10 {
                if reg
                    .create(
                        owner.clone(),
                        format!("SELECT {idx}"),
                        PreparedStatementInfo::default(),
                    )
                    .is_ok()
                {
                    created += 1;
                }
            }
            created
        }));
    }
    let mut total_created = 0usize;
    for t in threads {
        let count = t.join().unwrap();
        assert!(count <= 5, "per-principal cap exceeded: {count}");
        total_created += count;
    }
    assert_eq!(
        total_created, 12,
        "global cap must be exact without oversubscription"
    );
    assert_eq!(registry.len(), 12);
}

#[tokio::test]
async fn inprocess_flight_sql_rejects_transactions_and_excessive_filters() {
    let adapter = VertebraFlightSqlAdapter::new(
        Arc::new(TestFlightSqlBackend),
        Arc::new(AllowAnonymousFlightAuth),
    );

    let tx_stmt = CommandStatementQuery {
        query: "SELECT 1".to_owned(),
        transaction_id: Some(Bytes::from_static(b"tx-1")),
    };
    let err = adapter
        .get_flight_info(Request::new(FlightDescriptor::new_cmd(
            tx_stmt.as_any().encode_to_vec(),
        )))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);

    let tx_prep = ActionCreatePreparedStatementRequest {
        query: "SELECT $1".to_owned(),
        transaction_id: Some(Bytes::from_static(b"tx-1")),
    };
    let err = adapter
        .do_action(Request::new(Action {
            r#type: "CreatePreparedStatement".to_owned(),
            body: tx_prep.as_any().encode_to_vec().into(),
        }))
        .await
        .err()
        .expect("transaction_id must be rejected");
    assert_eq!(err.code(), Code::Unimplemented);

    let huge_sql_info = CommandGetSqlInfo {
        info: (0..300u32).collect(),
    };
    let err = adapter
        .get_flight_info(Request::new(FlightDescriptor::new_cmd(
            huge_sql_info.as_any().encode_to_vec(),
        )))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn loopback_mtls_required_rejects_client_without_certificate() {
    let fixture = build_mtls_fixture(true);
    let backend = Arc::new(TestFlightBackend::new(None));
    let config = FlightServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        tls: Some(fixture.server_acceptor.clone()),
        enable_h2c: false,
        ..FlightServerConfig::default()
    };
    let server = FlightServer::bind_backend(config, backend, Arc::new(AllowAnonymousFlightAuth))
        .expect("bind mTLS server");
    let addr = server.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move { server.serve(shutdown_rx).await });

    let tls = ClientTlsConfig::new()
        .domain_name("localhost")
        .ca_certificate(Certificate::from_pem(&fixture.ca_pem));
    let connect_or_rpc_failed = match Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
    {
        Err(_) => true,
        Ok(channel) => {
            let mut client = FlightServiceClient::new(channel);
            client.list_flights(Criteria::default()).await.is_err()
        }
    };
    assert!(
        connect_or_rpc_failed,
        "mTLS ClientAuthMode::Required must reject clients without a valid client certificate"
    );

    let _ = shutdown_tx.send(true);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn loopback_flight_sql_multi_batch_params_and_schema_mismatch_rejection() {
    let adapter = VertebraFlightSqlAdapter::new(
        Arc::new(TestFlightSqlBackend),
        Arc::new(AllowAnonymousFlightAuth),
    );
    let config = FlightServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        enable_h2c: true,
        ..FlightServerConfig::default()
    };
    let server = FlightServer::bind(config, adapter).expect("bind Flight SQL");
    let addr = server.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move { server.serve(shutdown_rx).await });

    let channel = connect_h2c(addr).await;
    let mut client = FlightSqlServiceClient::new(channel);
    let mut prepared = client.prepare("SELECT $1".to_owned(), None).await.unwrap();

    // Wrong parameter schema fails closed with InvalidArgument.
    let bad_schema = Arc::new(Schema::new(vec![Field::new(
        "wrong",
        DataType::Utf8,
        false,
    )]));
    let bad_batch =
        RecordBatch::try_new(bad_schema, vec![Arc::new(StringArray::from(vec!["nope"]))]).unwrap();
    prepared.set_parameters(bad_batch).unwrap();
    assert!(prepared.execute().await.is_err());

    // Multi-batch parameter DoPut concatenates cleanly and binds combined rows.
    let param_schema = Arc::new(Schema::new(vec![Field::new(
        "multiplier",
        DataType::Int64,
        false,
    )]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&param_schema),
        vec![Arc::new(Int64Array::from(vec![3]))],
    )
    .unwrap();
    let b2 = RecordBatch::try_new(
        Arc::clone(&param_schema),
        vec![Arc::new(Int64Array::from(vec![4]))],
    )
    .unwrap();
    let create_cmd = ActionCreatePreparedStatementRequest {
        query: "SELECT $1".to_owned(),
        transaction_id: None,
    };
    let mut act_stream = client
        .do_action(Action {
            r#type: "CreatePreparedStatement".to_owned(),
            body: create_cmd.as_any().encode_to_vec().into(),
        })
        .await
        .unwrap();
    let act_item = act_stream.message().await.unwrap().unwrap();
    let created: ActionCreatePreparedStatementResult = Any::decode(&*act_item.body)
        .unwrap()
        .unpack()
        .unwrap()
        .unwrap();
    let handle = created.prepared_statement_handle;

    let bind_cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: handle.clone(),
    };
    let bind_desc = FlightDescriptor::new_cmd(bind_cmd.as_any().encode_to_vec());
    let frames: Vec<FlightData> = FlightDataEncoderBuilder::new()
        .with_schema(param_schema)
        .with_flight_descriptor(Some(bind_desc))
        .build(futures_util::stream::iter(vec![Ok(b1), Ok(b2)]))
        .try_collect()
        .await
        .unwrap();
    let mut put_stream = client
        .do_put(futures_util::stream::iter(frames))
        .await
        .unwrap();
    assert!(put_stream.message().await.unwrap().is_some());

    let exec_info = client
        .inner_mut()
        .get_flight_info(FlightDescriptor::new_cmd(bind_cmd.as_any().encode_to_vec()))
        .await
        .unwrap()
        .into_inner();
    let out_batches: Vec<RecordBatch> = client
        .do_get(exec_info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let ids = out_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(0), 30);

    let _ = shutdown_tx.send(true);
    task.await.unwrap().unwrap();
}
