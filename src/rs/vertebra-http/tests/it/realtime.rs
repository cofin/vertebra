//! Authorized realtime upgrades driven end to end against a scripted stand-in worker.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::StatusCode;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::tungstenite::{Error as WsError, http::Response as WsResponse};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use vertebra_core::realtime::{GrantPut, GrantRecord};
use vertebra_core::util::unix_now_ms;
use vertebra_http::batcher::{Batch, BatchLimit, PendingResponse, RequestBatcher};
use vertebra_http::config::{RealtimeMountConfig, ServerConfig};
use vertebra_http::dispatcher::Dispatcher;
use vertebra_http::pubsub::PubSubBroker;
use vertebra_http::realtime::{
    GrantStore, LocalGrantTable, RealtimeIngress, RealtimeOp, ReplyRecord, decode_reply,
    ticket_digest,
};
use vertebra_http::routing::{REALTIME_HANDLER_ID, RouteTable, Router};
use vertebra_http::server::{self, ServerState};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;
/// Path, request headers, and expected status of one rejected upgrade.
type RejectionCase = (&'static str, Vec<(&'static str, String)>, StatusCode);
type Upgrade = Result<(Client, WsResponse<Option<Vec<u8>>>), WsError>;

const ORIGIN: &str = "https://app.test";
const LIVE_STATE: &str = "vertebra.livestate.v1";

/// One operation the stand-in worker answered.
#[derive(Debug, Clone)]
struct Recorded {
    op: u8,
    conn_id: u64,
    headers: Vec<(String, String)>,
    session: Vec<u8>,
    payload: Vec<u8>,
    code: u16,
    started: Instant,
    ended: Instant,
}

#[derive(Default)]
struct WorkerState {
    log: Mutex<Vec<Recorded>>,
    sessions: Mutex<HashMap<u64, Vec<u8>>>,
    rechecks: Mutex<HashMap<u64, u32>>,
}

struct Harness {
    addr: SocketAddr,
    grants: Arc<GrantStore>,
    pubsub: Arc<PubSubBroker>,
    worker: Arc<WorkerState>,
    shutdown: Option<oneshot::Sender<()>>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Harness {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        self.server.abort();
    }
}

fn mount(prefix: &str, recheck_ms: u64, allow_insecure_loopback: bool) -> RealtimeMountConfig {
    RealtimeMountConfig {
        path_prefix: prefix.to_owned(),
        audience: "app".to_owned(),
        origins: vec![ORIGIN.to_owned()],
        protocols: vec![LIVE_STATE.to_owned()],
        socket_credentials: true,
        cookie_credentials: false,
        recheck_ms,
        max_pending: 64,
        allow_insecure_loopback,
    }
}

fn record(kind: u8, value: &[u8]) -> Vec<u8> {
    let mut out = vec![kind];
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    out.extend_from_slice(value);
    out
}

fn decode_headers(raw: &[u8]) -> Vec<(String, String)> {
    let mut headers = Vec::new();
    let mut at = 0;
    while at < raw.len() {
        let name_len = usize::from(raw[at]);
        let name = String::from_utf8_lossy(&raw[at + 1..at + 1 + name_len]).into_owned();
        at += 1 + name_len;
        let value_len = usize::from(u16::from_le_bytes([raw[at], raw[at + 1]]));
        let value = String::from_utf8_lossy(&raw[at + 2..at + 2 + value_len]).into_owned();
        at += 2 + value_len;
        headers.push((name, value));
    }
    headers
}

fn read_u16(raw: &[u8], at: usize) -> usize {
    usize::from(u16::from_le_bytes([raw[at], raw[at + 1]]))
}

async fn answer(
    worker: &WorkerState,
    path: &str,
    raw: &[u8],
    headers: &[u8],
) -> (u16, Vec<u8>, Recorded) {
    let started = Instant::now();
    let op = raw[0];
    let conn_id = u64::from_le_bytes(raw[1..9].try_into().unwrap());
    let mut recorded = Recorded {
        op,
        conn_id,
        headers: decode_headers(headers),
        session: Vec::new(),
        payload: Vec::new(),
        code: 0,
        started,
        ended: started,
    };
    let topic = path.rsplit('/').next().unwrap_or_default();
    let prefix = &path[..path.len() - topic.len() - 1];
    let reply = match op {
        1 => {
            let ip_len = usize::from(raw[9]);
            let origin_at = 10 + ip_len;
            let session_at = origin_at + 2 + read_u16(raw, origin_at);
            let session = raw[session_at + 2..session_at + 2 + read_u16(raw, session_at)].to_vec();
            recorded.session.clone_from(&session);
            let bearer = recorded
                .headers
                .iter()
                .any(|(name, value)| name == "authorization" && value == "Bearer ok");
            worker
                .sessions
                .lock()
                .unwrap()
                .insert(conn_id, session.clone());
            let now = unix_now_ms();
            let expiry = match session.as_slice() {
                b"brief" => now + 150,
                b"past" => now - 1_000,
                _ => now + 60_000,
            };
            let room = format!("\u{0}rt:{prefix}:{topic}");
            match session.as_slice() {
                b"deny" => (403, Vec::new()),
                b"" if !bearer => (401, Vec::new()),
                b"untopic" => (200, record(4, &expiry.to_le_bytes())),
                b"greet" => {
                    let mut body = record(1, b"hello");
                    body.extend(record(3, room.as_bytes()));
                    body.extend(record(4, &expiry.to_le_bytes()));
                    (200, body)
                }
                _ => {
                    let mut body = record(3, room.as_bytes());
                    body.extend(record(4, &expiry.to_le_bytes()));
                    (200, body)
                }
            }
        }
        2 => {
            let payload = raw[9..].to_vec();
            recorded.payload.clone_from(&payload);
            match payload.first() {
                Some(b'D') => {
                    let mut body = record(1, &[b"direct:".as_slice(), &payload].concat());
                    body.extend(record(2, &[b"pub:".as_slice(), &payload].concat()));
                    (200, body)
                }
                Some(b'S') => {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    (200, record(1, &payload))
                }
                Some(b'M') => (400, Vec::new()),
                Some(b'U') => (410, Vec::new()),
                _ => (200, Vec::new()),
            }
        }
        3 => {
            let session = worker
                .sessions
                .lock()
                .unwrap()
                .get(&conn_id)
                .cloned()
                .unwrap_or_default();
            let mut rechecks = worker.rechecks.lock().unwrap();
            let count = rechecks.entry(conn_id).or_default();
            *count += 1;
            if session == b"revoke" && *count >= 3 {
                (403, Vec::new())
            } else {
                (204, Vec::new())
            }
        }
        4 => {
            recorded.code = u16::from_le_bytes([raw[9], raw[10]]);
            (204, Vec::new())
        }
        _ => (400, Vec::new()),
    };
    recorded.ended = Instant::now();
    (reply.0, reply.1, recorded)
}

async fn run_worker(mut rx: mpsc::Receiver<Batch>, worker: Arc<WorkerState>) {
    while let Some(batch) = rx.recv().await {
        for request in batch.requests {
            assert_eq!(request.handler_id, REALTIME_HANDLER_ID);
            let worker = Arc::clone(&worker);
            tokio::spawn(async move {
                let (status, body, recorded) = answer(
                    &worker,
                    request.path_and_query.path(),
                    &request.body,
                    &request.headers_mp,
                )
                .await;
                worker.log.lock().unwrap().push(recorded);
                let _ = request.reply.send(PendingResponse::unary(
                    status,
                    Bytes::new(),
                    Bytes::from(body),
                ));
            });
        }
    }
}

async fn start() -> Harness {
    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let (dispatcher, direct_rx) = Dispatcher::new_direct(64);
    let dispatcher = Arc::new(dispatcher);
    let (_collector, collector_tx) =
        RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::default(), 16);
    let listener = server::bind_listener("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    let mounts = vec![
        mount("/live", 60_000, true),
        mount("/re", 50, true),
        mount("/strict", 60_000, false),
    ];
    let config = Arc::new(ServerConfig {
        bind: addr,
        drain_timeout: Duration::from_millis(200),
        realtime_mounts: mounts.clone(),
        enable_public_realtime: true,
        ..ServerConfig::default()
    });
    let grants = Arc::new(GrantStore::Local(LocalGrantTable::new(
        RealtimeIngress::capacity(&mounts),
    )));
    let state = ServerState::new(router, dispatcher, config, vec![collector_tx])
        .with_realtime(Arc::new(RealtimeIngress::new(&mounts, Arc::clone(&grants))));
    let pubsub = Arc::clone(&state.pubsub_broker);
    let worker = Arc::new(WorkerState::default());
    tokio::spawn(run_worker(direct_rx, Arc::clone(&worker)));
    let (shutdown, shutdown_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        server::run_with_listener_state(listener, state, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();
    });
    Harness {
        addr,
        grants,
        pubsub,
        worker,
        shutdown: Some(shutdown),
        server,
    }
}

fn ticket(seed: u32) -> String {
    format!("wsct.{seed:0>21}A.{seed:0>42}A")
}

fn grant(harness: &Harness, ticket: &str, topic: &str, session: &[u8]) {
    let now = unix_now_ms();
    let outcome = harness.grants.put(
        GrantRecord {
            digest: ticket_digest(ticket),
            mount: "/live".to_owned(),
            audience: "app".to_owned(),
            origin: ORIGIN.to_owned(),
            topic: topic.to_owned(),
            session: session.to_vec(),
            expires_at_ms: now + 60_000,
            session_expires_at_ms: now + 60_000,
        },
        now,
    );
    assert_eq!(outcome, GrantPut::Stored);
}

async fn connect(addr: SocketAddr, path: &str, headers: &[(&str, &str)]) -> Upgrade {
    let mut request = format!("ws://{addr}{path}").into_client_request().unwrap();
    for (name, value) in headers {
        request.headers_mut().append(
            http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.parse().unwrap(),
        );
    }
    tokio_tungstenite::connect_async(request).await
}

async fn connect_ticket(harness: &Harness, path: &str, ticket: &str) -> Client {
    let protocols = format!("{LIVE_STATE}, {ticket}");
    let (client, response) = connect(
        harness.addr,
        path,
        &[("Origin", ORIGIN), ("Sec-WebSocket-Protocol", &protocols)],
    )
    .await
    .expect("ticket upgrade accepted");
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    client
}

async fn rejected(harness: &Harness, path: &str, headers: &[(&str, &str)]) -> StatusCode {
    match connect(harness.addr, path, headers).await {
        Err(WsError::Http(response)) => {
            assert_eq!(
                response
                    .headers()
                    .get("cache-control")
                    .and_then(|value| value.to_str().ok()),
                Some("no-store"),
                "{path} {headers:?}"
            );
            assert!(response.body().as_deref().unwrap_or_default().is_empty());
            response.status()
        }
        Err(other) => panic!("expected an HTTP rejection, got {other:?}"),
        Ok(_) => panic!("upgrade accepted for {path} {headers:?}"),
    }
}

async fn next_binary(client: &mut Client) -> Bytes {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .expect("timed out waiting for a message")
            .expect("socket open")
            .expect("valid frame");
        match message {
            Message::Binary(bytes) => return bytes,
            Message::Ping(_) | Message::Pong(_) => {}
            other => panic!("expected a binary message, got {other:?}"),
        }
    }
}

async fn close_code(client: &mut Client) -> u16 {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), client.next())
            .await
            .expect("timed out waiting for close");
        match message {
            Some(Ok(Message::Close(Some(frame)))) => return u16::from(frame.code),
            Some(Ok(Message::Close(None))) | None | Some(Err(_)) => return 1006,
            Some(Ok(_)) => {}
        }
    }
}

async fn wait_for_op(harness: &Harness, op: u8, conn_id: Option<u64>) -> Recorded {
    let started = Instant::now();
    loop {
        if let Some(found) = harness
            .worker
            .log
            .lock()
            .unwrap()
            .iter()
            .find(|entry| entry.op == op && conn_id.is_none_or(|id| id == entry.conn_id))
        {
            return found.clone();
        }
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "op {op} never arrived"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn conn_id_for(harness: &Harness, session: &[u8]) -> u64 {
    harness
        .worker
        .log
        .lock()
        .unwrap()
        .iter()
        .find(|entry| entry.op == 1 && entry.session == session)
        .map(|entry| entry.conn_id)
        .expect("open recorded")
}

#[test]
fn operation_codec_and_reply_decoder_round_trip() {
    let open = RealtimeOp::Open {
        conn_id: 7,
        client_ip: "127.0.0.1",
        origin: Some(ORIGIN),
        session: b"blob",
    }
    .encode();
    assert_eq!(open[0], 1);
    assert_eq!(u64::from_le_bytes(open[1..9].try_into().unwrap()), 7);
    assert_eq!(&open[open.len() - 4..], b"blob");
    assert_eq!(
        RealtimeOp::Close {
            conn_id: 2,
            code: 1008
        }
        .encode()
        .as_ref(),
        [&[4u8][..], &2u64.to_le_bytes(), &1008u16.to_le_bytes()].concat()
    );

    let mut body = record(1, b"send");
    body.extend(record(2, b"pub"));
    body.extend(record(3, "\u{0}rt:/live:doc".as_bytes()));
    body.extend(record(4, &9u64.to_le_bytes()));
    let body = Bytes::from(body);
    assert_eq!(
        decode_reply(&body),
        Some(vec![
            ReplyRecord::Send(Bytes::from_static(b"send")),
            ReplyRecord::Publish(Bytes::from_static(b"pub")),
            ReplyRecord::Topic("\u{0}rt:/live:doc".to_owned()),
            ReplyRecord::Expiry(9),
        ])
    );
    assert_eq!(decode_reply(&body.slice(..body.len() - 1)), None);
    assert_eq!(decode_reply(&Bytes::from(record(9, b"x"))), None);
}

#[tokio::test]
async fn ticket_upgrade_is_accepted_once() {
    let harness = start().await;
    grant(&harness, &ticket(1), "doc", b"session");
    let protocols = format!("{LIVE_STATE}, {}", ticket(1));
    let (_client, response) = connect(
        harness.addr,
        "/live/doc",
        &[("Origin", ORIGIN), ("Sec-WebSocket-Protocol", &protocols)],
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert_eq!(
        response
            .headers()
            .get("sec-websocket-protocol")
            .and_then(|value| value.to_str().ok()),
        Some(LIVE_STATE)
    );
    let opened = wait_for_op(&harness, 1, None).await;
    assert_eq!(opened.session, b"session");

    let status = rejected(
        &harness,
        "/live/doc",
        &[("Origin", ORIGIN), ("Sec-WebSocket-Protocol", &protocols)],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn rejections_carry_no_store_and_expected_status() {
    let harness = start().await;
    let offer = |seed: u32| format!("{LIVE_STATE}, {}", ticket(seed));
    for seed in 1..=4 {
        grant(&harness, &ticket(seed), "doc", b"session");
    }
    grant(&harness, &ticket(5), "doc", b"deny");
    let two_tickets = format!("{}, {}", offer(1), ticket(2));
    let cases: Vec<RejectionCase> = vec![
        (
            "/live/doc",
            vec![
                ("Origin", "https://evil.test".to_owned()),
                ("Sec-WebSocket-Protocol", offer(1)),
            ],
            StatusCode::FORBIDDEN,
        ),
        (
            "/live/doc",
            vec![
                ("Origin", ORIGIN.to_owned()),
                ("Origin", ORIGIN.to_owned()),
                ("Sec-WebSocket-Protocol", offer(1)),
            ],
            StatusCode::FORBIDDEN,
        ),
        (
            "/live/doc",
            vec![
                ("Origin", ORIGIN.to_owned()),
                ("Sec-WebSocket-Protocol", two_tickets),
            ],
            StatusCode::FORBIDDEN,
        ),
        (
            "/live/doc",
            vec![
                ("Origin", ORIGIN.to_owned()),
                (
                    "Sec-WebSocket-Protocol",
                    format!("{LIVE_STATE}, wsct.{}", ticket(1)),
                ),
            ],
            StatusCode::FORBIDDEN,
        ),
        (
            "/live/doc",
            vec![
                ("Origin", ORIGIN.to_owned()),
                ("Sec-WebSocket-Protocol", format!("{LIVE_STATE}, wsct.")),
            ],
            StatusCode::FORBIDDEN,
        ),
        (
            "/live/doc",
            vec![
                ("Origin", ORIGIN.to_owned()),
                ("Sec-WebSocket-Protocol", ticket(1)),
            ],
            StatusCode::FORBIDDEN,
        ),
        (
            "/live/doc",
            vec![
                ("Origin", ORIGIN.to_owned()),
                ("Sec-WebSocket-Protocol", offer(99)),
            ],
            StatusCode::UNAUTHORIZED,
        ),
        (
            "/live/other",
            vec![
                ("Origin", ORIGIN.to_owned()),
                ("Sec-WebSocket-Protocol", offer(2)),
            ],
            StatusCode::UNAUTHORIZED,
        ),
        (
            "/live/doc",
            vec![
                ("Origin", ORIGIN.to_owned()),
                ("Sec-WebSocket-Protocol", offer(2)),
            ],
            StatusCode::UNAUTHORIZED,
        ),
        (
            "/strict/doc",
            vec![
                ("Origin", ORIGIN.to_owned()),
                ("Sec-WebSocket-Protocol", offer(3)),
            ],
            StatusCode::FORBIDDEN,
        ),
        (
            "/live/doc",
            vec![
                ("Origin", ORIGIN.to_owned()),
                ("Sec-WebSocket-Protocol", offer(5)),
            ],
            StatusCode::FORBIDDEN,
        ),
        ("/live/doc", vec![], StatusCode::UNAUTHORIZED),
    ];
    for (path, headers, expected) in cases {
        let borrowed: Vec<(&str, &str)> = headers
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        assert_eq!(
            rejected(&harness, path, &borrowed).await,
            expected,
            "{path} {headers:?}"
        );
    }
    let _ = connect_ticket(&harness, "/live/doc", &ticket(4)).await;
}

#[tokio::test]
async fn open_headers_exclude_credentials_on_ticket_path() {
    let harness = start().await;
    grant(&harness, &ticket(1), "doc", b"session");
    let protocols = format!("{LIVE_STATE}, {}", ticket(1));
    let (_client, _) = connect(
        harness.addr,
        "/live/doc",
        &[
            ("Origin", ORIGIN),
            ("Sec-WebSocket-Protocol", &protocols),
            ("Authorization", "Bearer ok"),
            ("Cookie", "sid=1"),
            ("X-Trace", "abc"),
        ],
    )
    .await
    .unwrap();
    let opened = wait_for_op(&harness, 1, None).await;
    let names: Vec<&str> = opened
        .headers
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    assert!(names.contains(&"x-trace"));
    for dropped in ["authorization", "cookie", "sec-websocket-protocol"] {
        assert!(!names.contains(&dropped), "{dropped} forwarded");
    }
}

#[tokio::test]
async fn socket_credential_path_forwards_authorization() {
    let harness = start().await;
    let (_client, response) = connect(
        harness.addr,
        "/live/doc",
        &[
            ("Authorization", "Bearer ok"),
            ("Cookie", "sid=1"),
            ("Sec-WebSocket-Protocol", LIVE_STATE),
        ],
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let opened = wait_for_op(&harness, 1, None).await;
    assert!(opened.session.is_empty());
    assert!(
        opened
            .headers
            .iter()
            .any(|(name, value)| name == "authorization" && value == "Bearer ok")
    );
    assert!(!opened.headers.iter().any(|(name, _)| name == "cookie"));
}

#[tokio::test]
async fn frame_reply_sends_direct_and_publishes() {
    let harness = start().await;
    grant(&harness, &ticket(1), "doc", b"greet");
    grant(&harness, &ticket(2), "doc", b"b");
    let mut first = connect_ticket(&harness, "/live/doc", &ticket(1)).await;
    let mut second = connect_ticket(&harness, "/live/doc", &ticket(2)).await;
    assert_eq!(next_binary(&mut first).await, Bytes::from_static(b"hello"));

    first
        .send(Message::Binary(Bytes::from_static(b"D1")))
        .await
        .unwrap();
    let mut seen = vec![next_binary(&mut first).await, next_binary(&mut first).await];
    seen.sort();
    assert_eq!(
        seen,
        vec![
            Bytes::from_static(b"direct:D1"),
            Bytes::from_static(b"pub:D1")
        ]
    );
    assert_eq!(
        next_binary(&mut second).await,
        Bytes::from_static(b"pub:D1")
    );

    harness
        .pubsub
        .pubsub_publish("\u{0}rt:/live:doc", Bytes::from_static(b"text"), None);
    assert_eq!(next_binary(&mut second).await, Bytes::from_static(b"text"));
}

#[tokio::test]
async fn frames_are_serialized_per_connection() {
    let harness = start().await;
    grant(&harness, &ticket(1), "doc", b"serial");
    let mut client = connect_ticket(&harness, "/live/doc", &ticket(1)).await;
    for payload in [b"S1", b"S2", b"S3"] {
        client
            .send(Message::Binary(Bytes::from_static(payload)))
            .await
            .unwrap();
    }
    for payload in [b"S1", b"S2", b"S3"] {
        assert_eq!(next_binary(&mut client).await, Bytes::from_static(payload));
    }
    let frames: Vec<Recorded> = harness
        .worker
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|entry| entry.op == 2)
        .cloned()
        .collect();
    let payloads: Vec<&[u8]> = frames
        .iter()
        .map(|entry| entry.payload.as_slice())
        .collect();
    assert_eq!(payloads, vec![b"S1".as_slice(), b"S2", b"S3"]);
    for pair in frames.windows(2) {
        assert!(
            pair[0].ended <= pair[1].started,
            "frame operations overlapped"
        );
    }
}

#[tokio::test]
async fn expiry_closes_with_1008() {
    let harness = start().await;
    grant(&harness, &ticket(1), "doc", b"brief");
    let mut client = connect_ticket(&harness, "/live/doc", &ticket(1)).await;
    assert_eq!(close_code(&mut client).await, 1008);

    grant(&harness, &ticket(2), "doc", b"past");
    let protocols = format!("{LIVE_STATE}, {}", ticket(2));
    let status = rejected(
        &harness,
        "/live/doc",
        &[("Origin", ORIGIN), ("Sec-WebSocket-Protocol", &protocols)],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn open_reply_without_topic_is_502() {
    let harness = start().await;
    grant(&harness, &ticket(1), "doc", b"untopic");
    let protocols = format!("{LIVE_STATE}, {}", ticket(1));
    let status = rejected(
        &harness,
        "/live/doc",
        &[("Origin", ORIGIN), ("Sec-WebSocket-Protocol", &protocols)],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn recheck_denial_closes_with_1008_and_keep_stays_open() {
    let harness = start().await;
    let now = unix_now_ms();
    for (seed, session) in [(1, b"revoke".as_slice()), (2, b"keep")] {
        let outcome = harness.grants.put(
            GrantRecord {
                digest: ticket_digest(&ticket(seed)),
                mount: "/re".to_owned(),
                audience: "app".to_owned(),
                origin: ORIGIN.to_owned(),
                topic: "doc".to_owned(),
                session: session.to_vec(),
                expires_at_ms: now + 60_000,
                session_expires_at_ms: now + 60_000,
            },
            now,
        );
        assert_eq!(outcome, GrantPut::Stored);
    }
    let mut revoked = connect_ticket(&harness, "/re/doc", &ticket(1)).await;
    let mut kept = connect_ticket(&harness, "/re/doc", &ticket(2)).await;
    assert_eq!(close_code(&mut revoked).await, 1008);
    let kept_id = conn_id_for(&harness, b"keep");
    let started = Instant::now();
    while harness
        .worker
        .rechecks
        .lock()
        .unwrap()
        .get(&kept_id)
        .copied()
        < Some(4)
    {
        assert!(started.elapsed() < Duration::from_secs(3));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    kept.send(Message::Binary(Bytes::from_static(b"S9")))
        .await
        .unwrap();
    assert_eq!(next_binary(&mut kept).await, Bytes::from_static(b"S9"));
}

#[tokio::test]
async fn text_malformed_and_unknown_connection_close_codes() {
    let harness = start().await;
    let cases: [(u32, Message, u16); 3] = [
        (1, Message::Text("hi".into()), 1003),
        (2, Message::Binary(Bytes::from_static(b"M")), 1007),
        (3, Message::Binary(Bytes::from_static(b"U")), 1012),
    ];
    for (seed, message, expected) in cases {
        grant(&harness, &ticket(seed), "doc", b"session");
        let mut client = connect_ticket(&harness, "/live/doc", &ticket(seed)).await;
        client.send(message).await.unwrap();
        assert_eq!(close_code(&mut client).await, expected);
    }
}

#[tokio::test]
async fn lagged_subscriber_closes_1013() {
    let harness = start().await;
    grant(&harness, &ticket(1), "doc", b"session");
    let mut client = connect_ticket(&harness, "/live/doc", &ticket(1)).await;
    let payload = Bytes::from(vec![7u8; 16 * 1024]);
    for _ in 0..600 {
        harness
            .pubsub
            .pubsub_publish("\u{0}rt:/live:doc", payload.clone(), None);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    for _ in 0..1_500 {
        harness
            .pubsub
            .pubsub_publish("\u{0}rt:/live:doc", payload.clone(), None);
    }
    assert_eq!(close_code(&mut client).await, 1013);
}

#[tokio::test]
async fn close_op_is_sent_on_disconnect() {
    let harness = start().await;
    grant(&harness, &ticket(1), "doc", b"session");
    let mut client = connect_ticket(&harness, "/live/doc", &ticket(1)).await;
    let conn_id = conn_id_for(&harness, b"session");
    client.close(None).await.unwrap();
    let closed = wait_for_op(&harness, 4, Some(conn_id)).await;
    assert_eq!(closed.code, 1000);
}

#[tokio::test]
async fn private_topic_is_unreachable_from_public_endpoints() {
    let harness = start().await;
    let mut stream = TcpStream::connect(harness.addr).await.unwrap();
    stream
        .write_all(b"GET /__vertebra/sse/%00rt:%2Flive:doc HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut head = vec![0u8; 12];
    stream.read_exact(&mut head).await.unwrap();
    assert_eq!(&head, b"HTTP/1.1 404");

    let private_ws = connect(harness.addr, "/__vertebra/ws/%00rt:%2Flive:doc", &[]).await;
    assert!(
        private_ws.is_err(),
        "private topic upgraded on the public endpoint"
    );

    let (mut pattern, _) = connect(harness.addr, "/__vertebra/ws/*", &[])
        .await
        .unwrap();
    grant(&harness, &ticket(1), "doc", b"session");
    let mut room = connect_ticket(&harness, "/live/doc", &ticket(1)).await;
    harness
        .pubsub
        .pubsub_publish("\u{0}rt:/live:doc", Bytes::from_static(b"room"), None);
    assert_eq!(next_binary(&mut room).await, Bytes::from_static(b"room"));
    let leaked = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            match pattern.next().await {
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                other => return other,
            }
        }
    })
    .await;
    assert!(
        leaked.is_err(),
        "pattern subscriber saw a room frame: {leaked:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fan-out timing; run with --release -- --ignored --nocapture"]
async fn fanout_cost() {
    const SOCKETS: usize = 200;
    const FRAMES: usize = 1_000;
    let harness = start().await;
    let mut readers = Vec::with_capacity(SOCKETS);
    for _ in 0..SOCKETS {
        let (mut client, _) = connect(
            harness.addr,
            "/live/doc",
            &[
                ("Authorization", "Bearer ok"),
                ("Sec-WebSocket-Protocol", LIVE_STATE),
            ],
        )
        .await
        .unwrap();
        readers.push(tokio::spawn(async move {
            let mut received = 0usize;
            while received < FRAMES {
                match client.next().await {
                    Some(Ok(Message::Binary(_))) => received += 1,
                    Some(Ok(_)) => {}
                    _ => break,
                }
            }
            received
        }));
    }
    let payload = Bytes::from(vec![0x92u8; 5 * 1024]);
    let started = Instant::now();
    for _ in 0..FRAMES {
        harness
            .pubsub
            .pubsub_publish("\u{0}rt:/live:doc", payload.clone(), None);
        tokio::task::yield_now().await;
    }
    let publish_elapsed = started.elapsed();
    let mut delivered = 0usize;
    for reader in readers {
        delivered += reader.await.unwrap();
    }
    let elapsed = started.elapsed();
    println!(
        "fanout_cost: {SOCKETS} sockets x {FRAMES} frames of 5 KiB: {delivered} deliveries in {:.1} ms, {:.0} frames/s, {:.0} ns per delivery, {:.0} ns publish call",
        elapsed.as_secs_f64() * 1e3,
        FRAMES as f64 / elapsed.as_secs_f64(),
        elapsed.as_nanos() as f64 / delivered as f64,
        publish_elapsed.as_nanos() as f64 / FRAMES as f64,
    );
    assert_eq!(delivered, SOCKETS * FRAMES);
}
