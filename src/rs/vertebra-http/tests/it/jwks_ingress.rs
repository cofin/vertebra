//! End-to-end HTTP ingress integration tests for native Rust JWKS verification.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use bytes::Bytes;
use http::StatusCode;
use http_body_util::Full;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use rcgen::{KeyPair, PKCS_ECDSA_P256_SHA256};
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::{RwLock, oneshot};
use tokio::task::JoinHandle;
use vertebra_core::transport::{encode_headers_compact, iter_raw_headers};
use vertebra_http::batcher::{BatchLimit, RequestBatcher};
use vertebra_http::body::PendingResponse;
use vertebra_http::config::ServerConfig;
use vertebra_http::cors::CorsOffloadConfig;
use vertebra_http::dispatcher::Dispatcher;
use vertebra_http::jwks::JwksConfig;
use vertebra_http::routing::{RouteTable, Router};
use vertebra_http::server;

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

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn rsa_keypair_jwk(kid: &str) -> (EncodingKey, serde_json::Value) {
    let enc = EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY_PEM.as_bytes()).unwrap();
    let jwk = serde_json::json!({
        "kty": "RSA",
        "alg": "RS256",
        "use": "sig",
        "kid": kid,
        "n": TEST_RSA_N,
        "e": TEST_RSA_E,
    });
    (enc, jwk)
}

fn ec_keypair_jwk(kid: &str) -> (EncodingKey, serde_json::Value) {
    let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let enc = EncodingKey::from_ec_der(&key_pair.serialize_der());
    let raw = key_pair.public_key_raw();
    let point = &raw[raw.len() - 65..];
    assert_eq!(point[0], 0x04);
    let x = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&point[1..33]);
    let y = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&point[33..65]);
    let jwk = serde_json::json!({
        "kty": "EC",
        "crv": "P-256",
        "alg": "ES256",
        "use": "sig",
        "kid": kid,
        "x": x,
        "y": y,
    });
    (enc, jwk)
}

#[derive(Serialize)]
struct JwtPayload<'a> {
    sub: &'a str,
    iss: &'a str,
    aud: &'a str,
    exp: u64,
    scope: &'a str,
}

fn sign_token(
    alg: Algorithm,
    kid: &str,
    enc: &EncodingKey,
    sub: &str,
    iss: &str,
    aud: &str,
    exp: u64,
) -> String {
    let mut header = Header::new(alg);
    header.kid = Some(kid.to_owned());
    let payload = JwtPayload {
        sub,
        iss,
        aud,
        exp,
        scope: "read:items",
    };
    encode(&header, &payload, enc).unwrap()
}

struct MockJwksServer {
    addr: SocketAddr,
    jwks_json: Arc<RwLock<String>>,
    fetch_count: Arc<AtomicUsize>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl MockJwksServer {
    async fn start(initial_json: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let jwks_json = Arc::new(RwLock::new(initial_json));
        let fetch_count = Arc::new(AtomicUsize::new(0));
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

        let json_clone = Arc::clone(&jwks_json);
        let count_clone = Arc::clone(&fetch_count);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accept = listener.accept() => {
                        let Ok((stream, _)) = accept else {
                            break;
                        };
                        let json_inner = Arc::clone(&json_clone);
                        let count_inner = Arc::clone(&count_clone);
                        tokio::spawn(async move {
                            let svc = service_fn(move |_req: Request<hyper::body::Incoming>| {
                                let json_doc = Arc::clone(&json_inner);
                                let hits = Arc::clone(&count_inner);
                                async move {
                                    hits.fetch_add(1, Ordering::SeqCst);
                                    let body = json_doc.read().await.clone();
                                    Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-type", "application/json")
                                            .body(Full::new(Bytes::from(body)))
                                            .unwrap(),
                                    )
                                }
                            });
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        });

        Self {
            addr,
            jwks_json,
            fetch_count,
            shutdown_tx: Some(shutdown_tx),
            task,
        }
    }

    fn url(&self) -> String {
        format!("http://{}/.well-known/jwks.json", self.addr)
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.task.abort();
        let _ = self.task.await;
    }
}

struct IngressHarness {
    addr: SocketAddr,
    dispatched_count: Arc<AtomicUsize>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    collector_task: JoinHandle<()>,
    worker_task: JoinHandle<()>,
    server_task: JoinHandle<()>,
}

impl IngressHarness {
    async fn start(jwks_cfg: JwksConfig) -> Self {
        let mut table = RouteTable::new();
        table.insert("GET", "/api/me");
        table.insert("GET", "/public/info");
        table.insert("OPTIONS", "/api/me");
        let router = Arc::new(Router::from_table(table).unwrap());

        let (dispatcher, mut batch_rx) = Dispatcher::new_direct(64);
        let dispatcher = Arc::new(dispatcher);
        let (collector, collector_tx) =
            RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::default(), 64);
        let collector_task = tokio::spawn(collector.run());

        let dispatched_count = Arc::new(AtomicUsize::new(0));
        let worker_dispatched = Arc::clone(&dispatched_count);
        let worker_task = tokio::spawn(async move {
            while let Some(batch) = batch_rx.recv().await {
                for pending in batch.requests {
                    worker_dispatched.fetch_add(1, Ordering::SeqCst);
                    let mut hdrs: HashMap<String, String> = HashMap::new();
                    for (k, v) in iter_raw_headers(&pending.headers_mp) {
                        hdrs.insert(
                            String::from_utf8_lossy(k).to_ascii_lowercase(),
                            String::from_utf8_lossy(v).into_owned(),
                        );
                    }
                    let body_json = serde_json::json!({
                        "path": pending.path_and_query.path(),
                        "claims_header": hdrs.get("x-vertebra-jwt-claims"),
                        "sub_header": hdrs.get("x-vertebra-jwt-sub"),
                    })
                    .to_string();
                    let hdrs_mp = encode_headers_compact(&[(
                        b"content-type".as_slice(),
                        b"application/json".as_slice(),
                    )]);
                    let _ = pending.reply.send(PendingResponse::unary(
                        200,
                        Bytes::from(hdrs_mp),
                        Bytes::from(body_json),
                    ));
                }
            }
        });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let config = Arc::new(ServerConfig {
            bind: addr,
            jwks: Some(jwks_cfg),
            cors: Some(CorsOffloadConfig {
                allow_origins: vec!["https://app.example.com".to_owned()],
                allow_methods: vec!["GET".to_owned(), "OPTIONS".to_owned()],
                allow_headers: vec!["Authorization".to_owned()],
                allow_credentials: false,
                expose_headers: Vec::new(),
                max_age: 600,
                allow_origin_regex: None,
            }),
            ..ServerConfig::default()
        });

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            server::run_with_listener(
                listener,
                config,
                router,
                dispatcher,
                vec![collector_tx],
                async move {
                    let _ = shutdown_rx.await;
                },
            )
            .await
            .unwrap();
        });

        Self {
            addr,
            dispatched_count,
            shutdown_tx: Some(shutdown_tx),
            collector_task,
            worker_task,
            server_task,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.collector_task.abort();
        self.worker_task.abort();
        let _ = self.collector_task.await;
        let _ = self.worker_task.await;
        let _ = self.server_task.await;
    }
}

fn decode_b64url_claims(raw: &str) -> serde_json::Value {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw)
        .expect("valid base64url claims");
    serde_json::from_slice(&bytes).expect("valid JSON claims")
}

#[tokio::test]
async fn jwks_ingress_verifies_rsa_ec_strips_spoofed_rejects_invalid_and_rotates_keys() {
    let (rsa_enc, rsa_jwk) = rsa_keypair_jwk("rsa-1");
    let (ec_enc_1, ec_jwk_1) = ec_keypair_jwk("ec-1");
    let (ec_enc_2, ec_jwk_2) = ec_keypair_jwk("ec-2");
    let (rogue_ec_enc, _) = ec_keypair_jwk("ec-1");

    let initial_jwks = serde_json::json!({
        "keys": [rsa_jwk.clone(), ec_jwk_1.clone()]
    })
    .to_string();
    let mock_jwks = MockJwksServer::start(initial_jwks).await;

    let ingress = IngressHarness::start(JwksConfig {
        jwks_uri: Some(mock_jwks.url()),
        issuers: vec!["https://auth.example.com".to_owned()],
        audiences: vec!["vertebra-api".to_owned()],
        cache_ttl_secs: 300,
        refresh_cooldown_secs: 0,
        leeway_secs: 10,
        exclude_paths: vec!["/healthz".to_owned(), "/public/*".to_owned()],
        ..JwksConfig::default()
    })
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base = ingress.base_url();
    let exp_future = now_secs() + 300;

    // 1. Valid RS256 token + spoofed headers must be replaced by verified claims
    let rsa_token = sign_token(
        Algorithm::RS256,
        "rsa-1",
        &rsa_enc,
        "alice",
        "https://auth.example.com",
        "vertebra-api",
        exp_future,
    );
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&rsa_token)
        .header("x-vertebra-jwt-claims", "spoofed-claims")
        .header("x-vertebra-jwt-sub", "spoofed-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["sub_header"], "alice");
    let claims = decode_b64url_claims(body["claims_header"].as_str().unwrap());
    assert_eq!(claims["sub"], "alice");
    assert_eq!(claims["scope"], "read:items");
    assert_eq!(mock_jwks.fetch_count.load(Ordering::SeqCst), 1);
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 1);

    // 2. Valid ES256 token uses cached JWKS without hitting mock server again
    let ec_token_1 = sign_token(
        Algorithm::ES256,
        "ec-1",
        &ec_enc_1,
        "bob",
        "https://auth.example.com",
        "vertebra-api",
        exp_future,
    );
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&ec_token_1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["sub_header"], "bob");
    assert_eq!(mock_jwks.fetch_count.load(Ordering::SeqCst), 1);
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 2);

    // 3. Missing token -> 401 with WWW-Authenticate and never dispatched to Python worker
    let resp = client.get(format!("{base}/api/me")).send().await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        resp.headers()
            .get("www-authenticate")
            .and_then(|v| v.to_str().ok()),
        Some("Bearer error=\"invalid_token\"")
    );
    let err_json: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(err_json["error"], "invalid_token");
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 2);

    // 4. Invalid signature -> 401 and never dispatched
    let bad_sig_token = sign_token(
        Algorithm::ES256,
        "ec-1",
        &rogue_ec_enc,
        "mallory",
        "https://auth.example.com",
        "vertebra-api",
        exp_future,
    );
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&bad_sig_token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 2);

    // 5. Expired token -> 401 and never dispatched
    let expired_token = sign_token(
        Algorithm::ES256,
        "ec-1",
        &ec_enc_1,
        "bob",
        "https://auth.example.com",
        "vertebra-api",
        now_secs() - 120,
    );
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&expired_token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 2);

    // 6. Wrong issuer -> 401 and never dispatched
    let wrong_iss_token = sign_token(
        Algorithm::ES256,
        "ec-1",
        &ec_enc_1,
        "bob",
        "https://evil.example.com",
        "vertebra-api",
        exp_future,
    );
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&wrong_iss_token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 2);

    // 7. Wrong audience -> 401 and never dispatched
    let wrong_aud_token = sign_token(
        Algorithm::ES256,
        "ec-1",
        &ec_enc_1,
        "bob",
        "https://auth.example.com",
        "other-api",
        exp_future,
    );
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&wrong_aud_token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 2);

    // 8. Excluded path allowed without token, and spoofed claims headers are still stripped
    let resp = client
        .get(format!("{base}/public/info"))
        .header("x-vertebra-jwt-claims", "spoofed")
        .header("x-vertebra-jwt-sub", "spoofed-sub")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let public_body: serde_json::Value = resp.json().await.unwrap();
    assert!(public_body["claims_header"].is_null());
    assert!(public_body["sub_header"].is_null());
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 3);

    // 9. CORS OPTIONS preflight skips auth check and returns 204
    let resp = client
        .request(reqwest::Method::OPTIONS, format!("{base}/api/me"))
        .header("origin", "https://app.example.com")
        .header("access-control-request-method", "GET")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 3);

    // 10. Key rotation: mock server adds ec-2, new kid triggers JWKS refresh and succeeds with 200
    *mock_jwks.jwks_json.write().await = serde_json::json!({
        "keys": [rsa_jwk, ec_jwk_1, ec_jwk_2]
    })
    .to_string();
    let rotated_token = sign_token(
        Algorithm::ES256,
        "ec-2",
        &ec_enc_2,
        "carol",
        "https://auth.example.com",
        "vertebra-api",
        exp_future,
    );
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&rotated_token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["sub_header"], "carol");
    assert_eq!(mock_jwks.fetch_count.load(Ordering::SeqCst), 2);
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 4);

    ingress.shutdown().await;
    mock_jwks.shutdown().await;
}

#[tokio::test]
async fn jwks_ingress_respects_refresh_cooldown_on_unknown_kid() {
    let (ec_enc_1, ec_jwk_1) = ec_keypair_jwk("ec-1");
    let (ec_enc_2, ec_jwk_2) = ec_keypair_jwk("ec-2");
    let mock_jwks =
        MockJwksServer::start(serde_json::json!({ "keys": [ec_jwk_1] }).to_string()).await;

    let ingress = IngressHarness::start(JwksConfig {
        jwks_uri: Some(mock_jwks.url()),
        refresh_cooldown_secs: 60,
        ..JwksConfig::default()
    })
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base = ingress.base_url();
    let exp_future = now_secs() + 300;

    let token_1 = sign_token(
        Algorithm::ES256,
        "ec-1",
        &ec_enc_1,
        "user-1",
        "https://auth.example.com",
        "vertebra-api",
        exp_future,
    );
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&token_1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(mock_jwks.fetch_count.load(Ordering::SeqCst), 1);

    // Rotate key on mock server while cooldown (60s) has not elapsed
    *mock_jwks.jwks_json.write().await = serde_json::json!({ "keys": [ec_jwk_2] }).to_string();
    let token_2 = sign_token(
        Algorithm::ES256,
        "ec-2",
        &ec_enc_2,
        "user-2",
        "https://auth.example.com",
        "vertebra-api",
        exp_future,
    );
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&token_2)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(mock_jwks.fetch_count.load(Ordering::SeqCst), 1);

    ingress.shutdown().await;
    mock_jwks.shutdown().await;
}

#[tokio::test]
async fn jwks_ingress_rejects_non_object_payload_and_preserves_unpadded_claims_segment() {
    let (ec_enc, ec_jwk) = ec_keypair_jwk("ec-nonobj");
    let static_jwks = serde_json::json!({ "keys": [ec_jwk] }).to_string();

    let ingress = IngressHarness::start(JwksConfig {
        static_jwks_json: Some(static_jwks),
        ..JwksConfig::default()
    })
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base = ingress.base_url();

    // Non-object JSON array payload must be rejected with 401 and never dispatched
    let mut header = Header::new(Algorithm::ES256);
    header.kid = Some("ec-nonobj".to_owned());
    let array_token = encode(
        &header,
        &serde_json::json!(["not", "an", "object"]),
        &ec_enc,
    )
    .unwrap();
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&array_token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 0);

    // Valid token emits exact unpadded base64url payload segment without re-encoding
    let valid_token = sign_token(
        Algorithm::ES256,
        "ec-nonobj",
        &ec_enc,
        "dave",
        "https://auth.example.com",
        "vertebra-api",
        now_secs() + 300,
    );
    let expected_segment = valid_token.split('.').nth(1).unwrap().trim_end_matches('=');
    let resp = client
        .get(format!("{base}/api/me"))
        .bearer_auth(&valid_token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["sub_header"], "dave");
    assert_eq!(body["claims_header"].as_str(), Some(expected_segment));
    assert_eq!(ingress.dispatched_count.load(Ordering::SeqCst), 1);

    ingress.shutdown().await;
}
