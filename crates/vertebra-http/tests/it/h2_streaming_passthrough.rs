//! End-to-end HTTP/2 streaming request and response pass-through tests.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Frame};
use hyper_util::rt::{TokioExecutor, TokioIo};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde::Serialize;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

use vertebra_http::backpressure::{BackpressureConfig, CircuitBreakerConfig, CircuitState};
#[cfg(feature = "tls")]
use vertebra_http::body::full_body;
use vertebra_http::body::{BoxError, HttpResponse, StreamingBody, boxed_body};
use vertebra_http::config::ServerConfig;
use vertebra_http::dispatcher::Dispatcher;
use vertebra_http::grpc::{
    DEFAULT_MAX_GRPC_MESSAGE_SIZE, GrpcStatus, build_grpc_trailers, decode_grpc_frames,
    encode_grpc_frame,
};
use vertebra_http::jwks::JwksConfig;
use vertebra_http::routing::{RouteTable, Router};
#[cfg(feature = "tls")]
use vertebra_http::server::StreamingRequestContext;
use vertebra_http::server::{self, ServerState, StreamingService};

struct ChannelBody {
    rx: mpsc::Receiver<Result<Frame<Bytes>, BoxError>>,
}

impl Body for ChannelBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.rx.poll_recv(cx)
    }
}

struct BidiGrpcEchoService;

impl StreamingService for BidiGrpcEchoService {
    fn call(
        &self,
        req: Request<StreamingBody>,
    ) -> Pin<Box<dyn Future<Output = HttpResponse> + Send>> {
        Box::pin(async move {
            let (_parts, mut req_body) = req.into_parts();
            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, BoxError>>(8);

            tokio::spawn(async move {
                let mut pending = BytesMut::new();
                while let Some(frame_res) = req_body.frame().await {
                    let Ok(frame) = frame_res else {
                        return;
                    };
                    if let Ok(chunk) = frame.into_data() {
                        pending.extend_from_slice(&chunk);
                        if let Ok(frames) =
                            decode_grpc_frames(&mut pending, DEFAULT_MAX_GRPC_MESSAGE_SIZE)
                        {
                            for gframe in frames {
                                let mut out = BytesMut::new();
                                let mut echoed = b"echo:".to_vec();
                                echoed.extend_from_slice(&gframe.payload);
                                encode_grpc_frame(&echoed, false, &mut out);
                                if tx.send(Ok(Frame::data(out.freeze()))).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                }
                let trailers = build_grpc_trailers(GrpcStatus::Ok, None);
                let _ = tx.send(Ok(Frame::trailers(trailers))).await;
            });

            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/grpc+proto")
                .body(boxed_body(ChannelBody { rx }))
                .unwrap()
        })
    }
}

#[tokio::test]
async fn test_h2_streaming_bidi_grpc_echo_yields_frame_before_request_eof() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let cfg = Arc::new(ServerConfig {
        enable_h2c_prior_knowledge: true,
        drain_timeout: Duration::from_secs(2),
        ..ServerConfig::default()
    });
    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let (dispatcher_raw, _batch_rx) = Dispatcher::new_direct(8);
    let dispatcher = Arc::new(dispatcher_raw);
    let (collector_tx, _collector_rx) = mpsc::channel(8);
    let state = ServerState::new(router, dispatcher, cfg, vec![collector_tx])
        .with_streaming_service("/test.StreamService", Arc::new(BidiGrpcEchoService));

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        let _ = server::run_with_listener_state(listener, state, async {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tcp))
            .await
            .unwrap();
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    let (req_tx, req_rx) = mpsc::channel::<Result<Frame<Bytes>, BoxError>>(4);
    let req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/test.StreamService/BidiEcho")
        .header("content-type", "application/grpc+proto")
        .body(ChannelBody { rx: req_rx })
        .unwrap();

    let mut frame1 = BytesMut::new();
    encode_grpc_frame(b"ping-1", false, &mut frame1);
    req_tx.send(Ok(Frame::data(frame1.freeze()))).await.unwrap();

    // Send request while req_tx stays open — proves collect_request_body is bypassed.
    let resp = tokio::time::timeout(Duration::from_secs(3), sender.send_request(req))
        .await
        .expect("server must respond before request EOF")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut resp_body = resp.into_body();

    let first_resp_frame = tokio::time::timeout(Duration::from_secs(3), resp_body.frame())
        .await
        .expect("server must stream echo frame 1 while client request is still open")
        .expect("response frame 1 present")
        .expect("response frame 1 ok")
        .into_data()
        .expect("data frame 1");
    let mut buf1 = BytesMut::from(first_resp_frame.as_ref());
    let decoded1 = decode_grpc_frames(&mut buf1, DEFAULT_MAX_GRPC_MESSAGE_SIZE).unwrap();
    assert_eq!(decoded1.len(), 1);
    assert_eq!(decoded1[0].payload, Bytes::from_static(b"echo:ping-1"));

    // Now send frame 2 and close client request stream.
    let mut frame2 = BytesMut::new();
    encode_grpc_frame(b"ping-2", false, &mut frame2);
    req_tx.send(Ok(Frame::data(frame2.freeze()))).await.unwrap();
    drop(req_tx);

    let mut saw_frame2 = false;
    let mut saw_trailers = None;
    while let Some(next) = tokio::time::timeout(Duration::from_secs(3), resp_body.frame())
        .await
        .expect("frame timeout")
    {
        let frame = next.expect("frame ok");
        match frame.into_data() {
            Ok(data) => {
                let mut buf2 = BytesMut::from(data.as_ref());
                let decoded2 =
                    decode_grpc_frames(&mut buf2, DEFAULT_MAX_GRPC_MESSAGE_SIZE).unwrap();
                assert_eq!(decoded2.len(), 1);
                assert_eq!(decoded2[0].payload, Bytes::from_static(b"echo:ping-2"));
                saw_frame2 = true;
            }
            Err(frame) => {
                if let Ok(trailers) = frame.into_trailers() {
                    saw_trailers = Some(trailers);
                }
            }
        }
    }
    assert!(saw_frame2, "must receive second echoed frame");
    let trailers = saw_trailers.expect("must receive gRPC trailers");
    assert_eq!(trailers.get("grpc-status").unwrap(), "0");

    // Verify segment-boundary isolation: /test.StreamServiceExtra/BidiEcho must not match.
    let extra_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/test.StreamServiceExtra/BidiEcho")
        .header("content-type", "application/grpc+proto")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let extra_tcp = TcpStream::connect(addr).await.unwrap();
    let (mut extra_sender, extra_conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(extra_tcp))
            .await
            .unwrap();
    let extra_conn_task = tokio::spawn(async move {
        let _ = extra_conn.await;
    });
    let extra_resp = extra_sender.send_request(extra_req).await.unwrap();
    assert_eq!(extra_resp.status(), StatusCode::NOT_FOUND);

    drop(extra_sender);
    let _ = extra_conn_task.await;
    drop(sender);
    let _ = conn_task.await;
    let _ = shutdown_tx.send(());
    let _ = server_task.await;
}

#[cfg(feature = "tls")]
struct ClientStreamCounterService;

#[cfg(feature = "tls")]
impl StreamingService for ClientStreamCounterService {
    fn call(
        &self,
        req: Request<StreamingBody>,
    ) -> Pin<Box<dyn Future<Output = HttpResponse> + Send>> {
        Box::pin(async move {
            let (parts, mut body) = req.into_parts();
            let ctx = parts
                .extensions
                .get::<StreamingRequestContext>()
                .cloned()
                .expect("StreamingRequestContext must be attached");
            let mut total_bytes = 0usize;
            while let Some(frame_res) = body.frame().await {
                let frame = frame_res.expect("request frame ok");
                if let Ok(data) = frame.into_data() {
                    total_bytes += data.len();
                }
            }
            let payload = serde_json::json!({
                "total_bytes": total_bytes,
                "secure": ctx.secure,
                "peer_cn": ctx.peer_identity.as_ref().and_then(|id| id.subject_cn.clone()),
                "peer_fp": ctx.peer_identity.as_ref().map(|id| id.sha256_fingerprint.clone()),
                "traceparent": ctx.trace_context.as_ref().map(|t| t.format_traceparent()),
                "grpc_timeout_ms": ctx.grpc_timeout.map(|d| d.as_millis() as u64),
            });
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(full_body(payload.to_string()))
                .unwrap()
        })
    }
}

#[cfg(feature = "tls")]
#[tokio::test]
async fn test_h2_streaming_tls_mtls_exceeds_unary_max_body_and_preserves_context() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use vertebra_http::config::TlsConfig;
    use vertebra_http::tls::{ClientAuthMode, MtlsConfig, extract_client_identity_from_der};

    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let mut ca_params = rcgen::CertificateParams::new(vec!["Test Root CA".to_string()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);

    let srv_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let srv_key = rcgen::KeyPair::generate().unwrap();
    let srv_cert = srv_params.signed_by(&srv_key, &ca_issuer).unwrap();

    let mut cli_params = rcgen::CertificateParams::new(vec!["flight-client".to_string()]).unwrap();
    cli_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "flight-client-cn");
    let cli_key = rcgen::KeyPair::generate().unwrap();
    let cli_cert = cli_params.signed_by(&cli_key, &ca_issuer).unwrap();
    let expected_identity = extract_client_identity_from_der(cli_cert.der().as_ref()).unwrap();

    let mut ca_file = NamedTempFile::new().unwrap();
    ca_file.write_all(ca_cert.pem().as_bytes()).unwrap();
    let mut srv_cert_file = NamedTempFile::new().unwrap();
    srv_cert_file.write_all(srv_cert.pem().as_bytes()).unwrap();
    let mut srv_key_file = NamedTempFile::new().unwrap();
    srv_key_file
        .write_all(srv_key.serialize_pem().as_bytes())
        .unwrap();

    let mut cfg = ServerConfig {
        tls: Some(
            TlsConfig {
                cert_path: srv_cert_file.path().to_path_buf(),
                key_path: srv_key_file.path().to_path_buf(),
                mtls: MtlsConfig {
                    mode: ClientAuthMode::Required,
                    client_ca_path: Some(ca_file.path().to_path_buf()),
                },
                ..Default::default()
            }
            .with_alpn_protocols(vec![b"h2".to_vec()]),
        ),
        drain_timeout: Duration::from_secs(2),
        ..ServerConfig::default()
    };
    cfg.payload_limits.max_body_size = 32 * 1024;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let (dispatcher_raw, _batch_rx) = Dispatcher::new_direct(8);
    let dispatcher = Arc::new(dispatcher_raw);
    let (collector_tx, _collector_rx) = mpsc::channel(8);
    let state = ServerState::new(router, dispatcher, Arc::new(cfg), vec![collector_tx])
        .with_streaming_service(
            "/arrow.flight.protocol.FlightService",
            Arc::new(ClientStreamCounterService),
        );

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        let _ = server::run_with_listener_state(listener, state, async {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(ca_cert.der().clone()).unwrap();
    let mut client_tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(root_store)
    .with_client_auth_cert(
        vec![cli_cert.der().clone()],
        rustls::pki_types::PrivateKeyDer::try_from(cli_key.serialize_der()).unwrap(),
    )
    .unwrap();
    client_tls.alpn_protocols = vec![b"h2".to_vec()];
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_tls));

    let tcp = TcpStream::connect(addr).await.unwrap();
    let tls_stream = connector
        .connect(
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
            tcp,
        )
        .await
        .unwrap();
    assert_eq!(
        tls_stream.get_ref().1.alpn_protocol(),
        Some(b"h2".as_slice())
    );

    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls_stream))
            .await
            .unwrap();
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    let (req_tx, req_rx) = mpsc::channel::<Result<Frame<Bytes>, BoxError>>(4);
    let req = Request::builder()
        .method(Method::POST)
        .uri("https://localhost/arrow.flight.protocol.FlightService/DoPut")
        .header("content-type", "application/grpc+proto")
        .header(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        )
        .header("grpc-timeout", "5S")
        .body(ChannelBody { rx: req_rx })
        .unwrap();

    let writer = tokio::spawn(async move {
        let chunk = Bytes::from(vec![b'x'; 32 * 1024]);
        for _ in 0..8 {
            req_tx.send(Ok(Frame::data(chunk.clone()))).await.unwrap();
        }
    });

    let resp = sender.send_request(req).await.unwrap();
    writer.await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body_bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(json["total_bytes"], 256 * 1024);
    assert_eq!(json["secure"], true);
    assert_eq!(json["peer_cn"], "flight-client-cn");
    assert_eq!(json["peer_fp"], expected_identity.sha256_fingerprint);
    assert_eq!(
        json["traceparent"],
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    );
    assert_eq!(json["grpc_timeout_ms"], 5000);

    drop(sender);
    let _ = conn_task.await;
    let _ = shutdown_tx.send(());
    let _ = server_task.await;
}

const TEST_RSA_PRIVATE_KEY_PEM: &str = concat!(
    "-----BEGIN PRIVATE KEY-----\n",
    "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDJTl8KiBfisWRw\n",
    "nP4tfbLiOa0io1rTfTen2IIYQgek3ET1isNNTWqeWSaD8mzOrVlLZlAaDZopzq4Z\n",
    "jzLNq9uwIDWPuCzZIVMIAGDpcI+cAuofDs9FGRh3x5fO78Z0ch4tfwAh3SZpcu4P\n",
    "LqPpU1FwvhfHftK5UdM0LHW57xhPPzu+lfVuBH8fRULmrqQJvDpcwb0QZtHCTs/z\n",
    "VWbLGhl1XCLUEI/95CnOVctJHeckgJL5chUXxDoXpZGyFfv8qz832BgO3LN7Hnn1\n",
    "w9gLsidb94Bmq/kA49esiXDECgcBSRgZmpYSOZOwibU9RI3nFtNGb6IpGiXhiqI9\n",
    "ci5V3jtFAgMBAAECggEAAN/7ltGaSqh3xdB5tUlUQiEjhMQTGTHm+N2tuCA4FH8k\n",
    "zL4XILBbjhAAgB2uQNvrY290Frm94gA2s5s2CpRGiTdT4pWABoGRTz1HE5r6sJls\n",
    "v7SLgn96ekW+i2DCW9gMZOXOhDw3F/9/q3yXWwzjjKyhyFpLSQNVnBXqb5m1lwXy\n",
    "M9Eej90qFDr3Or+Y+Met0LEvt3E+tYuPjVlLTmQFjZOTCB/Kqudq3mkUG8G9cV6Y\n",
    "YNN+RXjsHj7xsL3Rp+V6vua3B3hWjSnsqpl1u0CD0fBDOrbie2yCmK4n7C/0Hi7H\n",
    "wwZoSGXR+y0hdMEXuZXX0iXjv3pFBvr7+RQwxWggAQKBgQDo8f2xFAUIUVH7t6Rm\n",
    "nSN2XbVqOl2vdR47yoYS5HOxjgQtmgMqHQ4eusVIVirSStyGMs49ZtVGiL4cYqxs\n",
    "vECXDHyiL3dPCcSS8MkzYcGv5QjXsuQLHvp4my2REWNB9RVCADslTIetMEFoFm0T\n",
    "GvQz+RMvyJoGZl26mchwFGldRQKBgQDdOsGlqtjSc+TQ5q5YtZ0+phIzPZ1usbN4\n",
    "qdjEYp5SCGNU2/AFayqKSPgD/ulMtdiXzA2qK4I9h5xmRE/A/FJVhW66S29+6CAP\n",
    "/EGtfAYdFozsaZpjxCpYszagGVBnvViv9Y4KWUeyhN1lwfkbTLZ0jIiICt4Vp3Ci\n",
    "5k6Vp2RGAQKBgA/6IQtXMy0p3rSkGNuM5ZTFwp6hmDFjmApDzsRW9PR1qCW0jYkC\n",
    "6ygCaWuXtWItDkkKDQk7F1+6G0f5IJhopQl3Ksk49jbulZP6feJPTyiQTfX1aBy3\n",
    "KDjDc/GiPquUcrvPJj9dq2Seja3k8+A+lgdGiyFY4e+Ub9NPnubJD5z9AoGBALeA\n",
    "2kmpykne2eixv+JTWwgxRp18OU8tVTn8YJKdXsear5IfERvdhZ7I4fimhCweFnfr\n",
    "SVZi2phhGUj21tS0NzM7B9q9YdF5h8barjvRyVxtbR1YhzjD6YBDv0bTWI+ETsE9\n",
    "xMEuxzr73I1gdVnAqwNH4qQ9p3N8vQBSWtLl01YBAoGBAND7MuyVNdG+9pGItdFt\n",
    "k9pz3Vc9t+8Fn31K9HldC9ejmnBapfkgwLdJemLQaqAs6tkbG2ajlCqv7Y4ZAARc\n",
    "qkcDJbfy9jP/h7kvb/UNP21SxDscrKTAczxEm7PiTk3HPNOwx3/N6tPc+5HhR8LR\n",
    "8OwWavCVE6HreFLFfrEAgSgF\n",
    "-----END PRIVATE KEY-----\n"
);

const TEST_RSA_N: &str = "yU5fCogX4rFkcJz-LX2y4jmtIqNa0303p9iCGEIHpNxE9YrDTU1qnlkmg_Jszq1ZS2ZQGg2aKc6uGY8yzavbsCA1j7gs2SFTCABg6XCPnALqHw7PRRkYd8eXzu_GdHIeLX8AId0maXLuDy6j6VNRcL4Xx37SuVHTNCx1ue8YTz87vpX1bgR_H0VC5q6kCbw6XMG9EGbRwk7P81VmyxoZdVwi1BCP_eQpzlXLSR3nJICS-XIVF8Q6F6WRshX7_Ks_N9gYDtyzex559cPYC7InW_eAZqv5AOPXrIlwxAoHAUkYGZqWEjmTsIm1PUSN5xbTRm-iKRol4YqiPXIuVd47RQ";
const TEST_RSA_E: &str = "AQAB";

#[derive(Serialize)]
struct Claims {
    sub: String,
    exp: u64,
}

struct MiddlewareTestService {
    calls: Arc<AtomicUsize>,
    release_notify: Arc<tokio::sync::Notify>,
}

impl StreamingService for MiddlewareTestService {
    fn call(
        &self,
        req: Request<StreamingBody>,
    ) -> Pin<Box<dyn Future<Output = HttpResponse> + Send>> {
        let calls = Arc::clone(&self.calls);
        let notify = Arc::clone(&self.release_notify);
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            let mode = req
                .uri()
                .path()
                .rsplit('/')
                .next()
                .unwrap_or("ok")
                .to_string();
            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, BoxError>>(4);

            tokio::spawn(async move {
                match mode.as_str() {
                    "hold" => {
                        let _ = tx
                            .send(Ok(Frame::data(Bytes::from_static(b"chunk1"))))
                            .await;
                        notify.notified().await;
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = tx.send(Ok(Frame::trailers(trailers))).await;
                    }
                    "grpc-fail" => {
                        let _ = tx.send(Ok(Frame::data(Bytes::from_static(b"err")))).await;
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("13"));
                        let _ = tx.send(Ok(Frame::trailers(trailers))).await;
                    }
                    "ok-trailers" => {
                        let _ = tx.send(Ok(Frame::data(Bytes::from_static(b"ok")))).await;
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = tx.send(Ok(Frame::trailers(trailers))).await;
                    }
                    "stream-err" => {
                        let _ = tx.send(Err("synthetic stream failure".into())).await;
                    }
                    _ => {
                        let _ = tx.send(Ok(Frame::data(Bytes::from_static(b"ok")))).await;
                    }
                }
            });

            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/grpc+proto")
                .body(boxed_body(ChannelBody { rx }))
                .unwrap()
        })
    }
}

#[tokio::test]
async fn test_h2_streaming_preserves_jwks_timeout_and_permit_guard_accounting() {
    let static_jwks = serde_json::json!({
        "keys": [{
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "kid": "k1",
            "n": TEST_RSA_N,
            "e": TEST_RSA_E,
        }]
    })
    .to_string();
    let enc = EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY_PEM.as_bytes()).unwrap();
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some("k1".to_string());
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let token = encode(
        &header,
        &Claims {
            sub: "svc-user".to_string(),
            exp: now + 300,
        },
        &enc,
    )
    .unwrap();

    let mut cfg = ServerConfig {
        enable_h2c_prior_knowledge: true,
        jwks: Some(JwksConfig {
            static_jwks_json: Some(static_jwks),
            required: true,
            ..JwksConfig::default()
        }),
        drain_timeout: Duration::from_secs(2),
        ..ServerConfig::default()
    };
    cfg.payload_limits.max_body_size = 1024;

    let bp_cfg = BackpressureConfig {
        max_in_flight: 2,
        max_queue_depth: 0,
        circuit_breaker: CircuitBreakerConfig {
            failure_rate_threshold: 0.5,
            min_samples: 3,
            window: Duration::from_millis(200),
            half_open_probe_count: 1,
        },
        ..BackpressureConfig::default()
    };
    let (dispatcher_raw, _batch_rx) = Dispatcher::new_direct(8);
    let dispatcher = Arc::new(dispatcher_raw.with_backpressure(bp_cfg));
    let bp = Arc::clone(dispatcher.backpressure().unwrap());

    let calls = Arc::new(AtomicUsize::new(0));
    let release_notify = Arc::new(tokio::sync::Notify::new());
    let svc = Arc::new(MiddlewareTestService {
        calls: Arc::clone(&calls),
        release_notify: Arc::clone(&release_notify),
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let (collector_tx, _collector_rx) = mpsc::channel(8);
    let state = ServerState::new(router, dispatcher, Arc::new(cfg), vec![collector_tx])
        .with_streaming_service("/svc.Protected", svc);

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        let _ = server::run_with_listener_state(listener, state, async {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tcp))
            .await
            .unwrap();
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    // 1. Missing or invalid Bearer token -> 401 before service invocation.
    let unauth_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/svc.Protected/ok")
        .header("content-type", "application/grpc+proto")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let unauth_resp = sender.send_request(unauth_req).await.unwrap();
    assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let invalid_jwt_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/svc.Protected/ok")
        .header("authorization", "Bearer invalid.jwt.token")
        .header("content-type", "application/grpc+proto")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let invalid_jwt_resp = sender.send_request(invalid_jwt_req).await.unwrap();
    assert_eq!(invalid_jwt_resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // 2. Malformed grpc-timeout -> trailers-only grpc-status: 3 before service invocation.
    let bad_timeout_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/svc.Protected/ok")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/grpc+proto")
        .header("grpc-timeout", "invalid")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let bad_timeout_resp = sender.send_request(bad_timeout_req).await.unwrap();
    assert_eq!(bad_timeout_resp.status(), StatusCode::OK);
    assert_eq!(bad_timeout_resp.headers().get("grpc-status").unwrap(), "3");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(bp.snapshot().in_flight, 0);

    // 3. Open streaming RPC increments in_flight by exactly 1 (no double acquisition) and returns to 0 on completion.
    let hold_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/svc.Protected/hold")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/grpc+proto")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let hold_resp = sender.send_request(hold_req).await.unwrap();
    assert_eq!(hold_resp.status(), StatusCode::OK);
    let mut hold_body = hold_resp.into_body();
    let first = hold_body
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(first, Bytes::from_static(b"chunk1"));
    assert_eq!(
        bp.snapshot().in_flight,
        1,
        "streaming mount must hold exactly 1 OwnedAdmissionPermit"
    );
    release_notify.notify_one();
    let remaining = hold_body.collect().await.unwrap();
    assert_eq!(
        remaining
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .unwrap(),
        "0"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while bp.snapshot().in_flight != 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(bp.snapshot().in_flight, 0);

    // 3b. Early client disconnect drops PermitGuardBody mid-stream, releasing the permit without
    // falsely tripping the circuit breaker.
    let early_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/svc.Protected/hold")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/grpc+proto")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let early_resp = sender.send_request(early_req).await.unwrap();
    assert_eq!(early_resp.status(), StatusCode::OK);
    let mut early_body = early_resp.into_body();
    let early_first = early_body
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(early_first, Bytes::from_static(b"chunk1"));
    assert_eq!(bp.snapshot().in_flight, 1);
    drop(early_body);
    let early_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while bp.snapshot().in_flight != 0 && tokio::time::Instant::now() < early_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(bp.snapshot().in_flight, 0);
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Closed);
    release_notify.notify_one();

    // 4. Trailing non-zero grpc-status and stream frame Err both record failure once -> circuit
    // stays Closed after 1/2 (min_samples=3) and opens after stream-err (2/3 >= 0.5).
    let fail_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/svc.Protected/grpc-fail")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/grpc+proto")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let fail_resp = sender.send_request(fail_req).await.unwrap();
    assert_eq!(fail_resp.status(), StatusCode::OK);
    let fail_collected = fail_resp.into_body().collect().await.unwrap();
    assert_eq!(
        fail_collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .unwrap(),
        "13"
    );
    let fail_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while bp.snapshot().in_flight != 0 && tokio::time::Instant::now() < fail_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(bp.snapshot().in_flight, 0);
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Closed);

    let err_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/svc.Protected/stream-err")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/grpc+proto")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let err_resp = sender.send_request(err_req).await.unwrap();
    assert_eq!(err_resp.status(), StatusCode::OK);
    assert!(err_resp.into_body().collect().await.is_err());

    let cb_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while bp.snapshot().circuit_state != CircuitState::Open
        && tokio::time::Instant::now() < cb_deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(bp.snapshot().in_flight, 0);
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Open);

    // Next request must be rejected by circuit breaker (429) before hitting service.
    let calls_before_open = calls.load(Ordering::SeqCst);
    let open_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/svc.Protected/ok")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/grpc+proto")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let open_resp = sender.send_request(open_req).await.unwrap();
    assert_eq!(open_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(calls.load(Ordering::SeqCst), calls_before_open);

    // 5. After open window elapses, a successful trailer-terminated gRPC streaming RPC
    // transitions the circuit breaker from HalfOpen back to Closed.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let probe_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/svc.Protected/ok-trailers")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/grpc+proto")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let probe_resp = sender.send_request(probe_req).await.unwrap();
    assert_eq!(probe_resp.status(), StatusCode::OK);
    let probe_collected = probe_resp.into_body().collect().await.unwrap();
    assert_eq!(
        probe_collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .unwrap(),
        "0"
    );
    let recover_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while bp.snapshot().circuit_state != CircuitState::Closed
        && tokio::time::Instant::now() < recover_deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(bp.snapshot().in_flight, 0);
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Closed);

    drop(sender);
    let _ = conn_task.await;
    let _ = shutdown_tx.send(());
    let _ = server_task.await;
}
