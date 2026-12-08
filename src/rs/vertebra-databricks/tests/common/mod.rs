#![allow(
    dead_code,
    reason = "shared loopback test harness helpers are selectively used across integration test binaries"
)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use http::header::{CONTENT_TYPE, LOCATION};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::net::TcpListener;

/// Captured inbound HTTP request recorded by the loopback server.
#[derive(Clone, Debug)]
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
    pub headers: HashMap<String, String>,
    pub body: Bytes,
}

/// Thread-safe log of requests received by a loopback server.
#[derive(Clone, Debug, Default)]
pub struct RequestLog {
    entries: Arc<Mutex<Vec<RecordedRequest>>>,
}

impl RequestLog {
    pub fn push(&self, req: RecordedRequest) {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(req);
    }

    pub fn snapshot(&self) -> Vec<RecordedRequest> {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

/// HTTP response returned by a loopback handler closure.
#[derive(Clone, Debug)]
pub struct MockResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

impl MockResponse {
    pub fn json(status: u16, payload: Value) -> Self {
        Self {
            status,
            headers: vec![(CONTENT_TYPE.as_str().to_string(), "application/json".into())],
            body: Bytes::from(serde_json::to_vec(&payload).expect("serialize mock json")),
        }
    }

    pub fn bytes(status: u16, content_type: &str, body: impl Into<Bytes>) -> Self {
        Self {
            status,
            headers: vec![(CONTENT_TYPE.as_str().to_string(), content_type.to_string())],
            body: body.into(),
        }
    }

    pub fn redirect(status: u16, location: &str) -> Self {
        Self {
            status,
            headers: vec![(LOCATION.as_str().to_string(), location.to_string())],
            body: Bytes::new(),
        }
    }
}

/// Spawn a local HTTP/1.1 loopback server using a synchronous request handler.
pub async fn spawn_loopback<F>(handler: F) -> (SocketAddr, RequestLog)
where
    F: Fn(String, String, HashMap<String, String>, Bytes) -> MockResponse + Send + Sync + 'static,
{
    let handler = Arc::new(handler);
    spawn_loopback_async(move |method, path, headers, body| {
        let handler = Arc::clone(&handler);
        async move { handler(method, path, headers, body) }
    })
    .await
}

/// Spawn a local HTTP/1.1 loopback server using an async request handler.
pub async fn spawn_loopback_async<F, Fut>(handler: F) -> (SocketAddr, RequestLog)
where
    F: Fn(String, String, HashMap<String, String>, Bytes) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = MockResponse> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let addr = listener.local_addr().expect("loopback local_addr");
    let log = RequestLog::default();
    let log_bg = log.clone();
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let log_conn = log_bg.clone();
            let handler_conn = Arc::clone(&handler);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let log_req = log_conn.clone();
                    let handler_req = Arc::clone(&handler_conn);
                    async move {
                        let method = req.method().to_string();
                        let path = req.uri().to_string();
                        let mut headers = HashMap::new();
                        for (name, val) in req.headers() {
                            if let Ok(s) = val.to_str() {
                                headers.insert(name.as_str().to_ascii_lowercase(), s.to_string());
                            }
                        }
                        let body = req
                            .into_body()
                            .collect()
                            .await
                            .map(|c| c.to_bytes())
                            .unwrap_or_default();

                        log_req.push(RecordedRequest {
                            method: method.clone(),
                            path: path.clone(),
                            headers: headers.clone(),
                            body: body.clone(),
                        });

                        let mock = handler_req(method, path, headers, body).await;
                        let mut builder = Response::builder()
                            .status(StatusCode::from_u16(mock.status).unwrap_or(StatusCode::OK));
                        for (k, v) in mock.headers {
                            builder = builder.header(k, v);
                        }
                        let resp = builder
                            .body(Full::new(mock.body))
                            .expect("build mock response");
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });

    (addr, log)
}
