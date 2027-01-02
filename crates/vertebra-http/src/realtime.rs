//! Authorized realtime upgrades: the ingress grant store, the handshake checks, and the
//! connection task.
//!
//! A worker inserts a [`GrantRecord`] when it mints a ticket. The upgrade path parses the
//! ticket from `Sec-WebSocket-Protocol` with [`parse_offer`], hashes it with [`ticket_digest`],
//! spends the grant with [`GrantStore::consume`], and asks Python to open the connection with a
//! [`RealtimeOp`] under `REALTIME_HANDLER_ID`.

use std::collections::{BTreeSet, HashMap};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::body::ResponseBody;
use bytes::Bytes;
use http::header::{self, SEC_WEBSOCKET_PROTOCOL};
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderValue, Response, StatusCode};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::Role;
use tracing::debug;
use vertebra_core::realtime::{GRANT_DIGEST_BYTES, GrantPut, GrantRecord, SharedGrantTable};
use vertebra_core::util::unix_now_ms;

use crate::batcher::{PendingRequest, PendingResponse};
use crate::body::{HttpResponse, full_body};
use crate::config::RealtimeMountConfig;
use crate::dispatcher::DispatchBackend;
use crate::pubsub::is_private_topic;
use crate::response::CorrelationCancelGuard;
use crate::routing::REALTIME_HANDLER_ID;
use crate::server::ServerState;
use crate::ws_mount::{
    WebSocketHandshakeDecision, WsConfig, WsIncoming, WsOutgoing, build_h2_handshake_response,
    build_handshake_response, is_h2_websocket_connect_parts, is_websocket_upgrade_parts,
    run_ws_connection,
};

/// Prefix of the `Sec-WebSocket-Protocol` item that carries a connect token.
pub const TICKET_PREFIX: &str = "wsct.";
/// Length of the unpadded URL-safe base64 token identifier (16 random bytes).
pub const TICKET_ID_CHARS: usize = 22;
/// Length of the unpadded URL-safe base64 token secret (32 random bytes).
pub const TICKET_SECRET_CHARS: usize = 43;
/// Total ASCII length of a canonical connect token (`wsct.<22-char-id>.<43-char-secret>`).
pub const TICKET_CHARS: usize = TICKET_PREFIX.len() + TICKET_ID_CHARS + 1 + TICKET_SECRET_CHARS;

const TOPIC_MAX_BYTES: usize = 128;

struct LocalGrants {
    by_digest: HashMap<[u8; GRANT_DIGEST_BYTES], GrantRecord>,
    by_expiry: BTreeSet<(u64, [u8; GRANT_DIGEST_BYTES])>,
    max_pending: usize,
}

impl LocalGrants {
    fn drop_expired(&mut self, now_ms: u64) {
        while let Some(&(expires_at_ms, digest)) = self.by_expiry.first() {
            if expires_at_ms > now_ms {
                break;
            }
            self.by_expiry.pop_first();
            self.by_digest.remove(&digest);
        }
    }
}

/// In-process one-shot grant table with an exact capacity bound.
///
/// Grants are indexed by digest and ordered by expiry, so an insert into a full table of live
/// grants costs one ordered-set lookup.
pub struct LocalGrantTable {
    inner: Mutex<LocalGrants>,
}

impl LocalGrantTable {
    /// Create a table that holds at most `max_pending` live grants.
    pub fn new(max_pending: u32) -> Self {
        Self {
            inner: Mutex::new(LocalGrants {
                by_digest: HashMap::new(),
                by_expiry: BTreeSet::new(),
                max_pending: max_pending as usize,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, LocalGrants> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Insert a grant after dropping expired ones.
    ///
    /// An invalid or already expired record returns [`GrantPut::Full`], as
    /// [`SharedGrantTable::put`] does.
    pub fn put(&self, record: GrantRecord, now_ms: u64) -> GrantPut {
        let mut grants = self.lock();
        grants.drop_expired(now_ms);
        if record.expires_at_ms <= now_ms || record.validate().is_err() {
            return GrantPut::Full;
        }
        if grants.by_digest.contains_key(&record.digest) {
            return GrantPut::Duplicate;
        }
        if grants.by_digest.len() >= grants.max_pending {
            return GrantPut::Full;
        }
        grants
            .by_expiry
            .insert((record.expires_at_ms, record.digest));
        grants.by_digest.insert(record.digest, record);
        GrantPut::Stored
    }

    /// Remove and return a grant. An expired grant is removed and never returned.
    pub fn take(&self, digest: &[u8; GRANT_DIGEST_BYTES], now_ms: u64) -> Option<GrantRecord> {
        let mut grants = self.lock();
        let record = grants.by_digest.remove(digest)?;
        grants.by_expiry.remove(&(record.expires_at_ms, *digest));
        (record.expires_at_ms > now_ms).then_some(record)
    }

    /// Number of grants held, including expired grants not yet dropped.
    pub fn len(&self) -> usize {
        self.lock().by_digest.len()
    }

    /// Return `true` when the table holds no grant.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The ingress grant store: in-process for one process, shared memory across worker processes.
pub enum GrantStore {
    Local(LocalGrantTable),
    Shared(SharedGrantTable),
}

impl GrantStore {
    /// Insert a grant.
    pub fn put(&self, record: GrantRecord, now_ms: u64) -> GrantPut {
        match self {
            Self::Local(table) => table.put(record, now_ms),
            Self::Shared(table) => table.put(&record, now_ms),
        }
    }

    /// Spend the grant for `digest` and return it when all four bindings match.
    ///
    /// The grant is removed before the comparison, so a mismatch spends the ticket.
    pub fn consume(
        &self,
        digest: &[u8; GRANT_DIGEST_BYTES],
        mount: &str,
        audience: &str,
        origin: &str,
        topic: &str,
        now_ms: u64,
    ) -> Option<GrantRecord> {
        let record = match self {
            Self::Local(table) => table.take(digest, now_ms),
            Self::Shared(table) => table.take(digest, now_ms),
        }?;
        (record.mount.as_bytes() == mount.as_bytes()
            && record.audience.as_bytes() == audience.as_bytes()
            && record.origin.as_bytes() == origin.as_bytes()
            && record.topic.as_bytes() == topic.as_bytes())
        .then_some(record)
    }
}

/// One configured authorized realtime mount.
pub struct RealtimeMount {
    /// The offloaded mount configuration.
    pub config: RealtimeMountConfig,
    /// Interval between authorization rechecks.
    pub recheck: Duration,
}

/// Authorized realtime mounts served by this ingress, and the grant store they consume from.
pub struct RealtimeIngress {
    /// Mounts sorted by prefix length, longest first.
    pub mounts: Vec<RealtimeMount>,
    /// The ingress-owned grant store.
    pub grants: Arc<GrantStore>,
    next_conn_id: AtomicU64,
}

impl RealtimeIngress {
    /// Build the ingress state for `configs` over `grants`.
    pub fn new(configs: &[RealtimeMountConfig], grants: Arc<GrantStore>) -> Self {
        let mut mounts: Vec<RealtimeMount> = configs
            .iter()
            .map(|config| RealtimeMount {
                config: config.clone(),
                recheck: Duration::from_millis(config.recheck_ms.max(1)),
            })
            .collect();
        mounts.sort_by_key(|mount| std::cmp::Reverse(mount.config.path_prefix.len()));
        Self {
            mounts,
            grants,
            next_conn_id: AtomicU64::new(1),
        }
    }

    /// Return the mount and topic when `path` is `{path_prefix}/{topic}` with a valid topic.
    pub fn match_mount<'a>(&'a self, path: &'a str) -> Option<(&'a RealtimeMount, &'a str)> {
        self.mounts.iter().find_map(|mount| {
            let topic = path
                .strip_prefix(mount.config.path_prefix.as_str())?
                .strip_prefix('/')?;
            valid_topic(topic).then_some((mount, topic))
        })
    }

    /// Allocate a connection id, unique for the life of this ingress and never zero.
    pub fn next_conn_id(&self) -> u64 {
        self.next_conn_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Grant store capacity for `configs`: the saturating sum of `max_pending`.
    pub fn capacity(configs: &[RealtimeMountConfig]) -> u32 {
        configs.iter().fold(0u32, |total, config| {
            total.saturating_add(config.max_pending)
        })
    }
}

/// Return `true` when `topic` matches `[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}`.
pub fn valid_topic(topic: &str) -> bool {
    let Some((&first, rest)) = topic.as_bytes().split_first() else {
        return false;
    };
    topic.len() <= TOPIC_MAX_BYTES
        && (first.is_ascii_alphanumeric() || first == b'_')
        && rest
            .iter()
            .all(|&byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b':' | b'-'))
}

/// Return `true` when `origin` equals an entry of `origins` byte for byte.
///
/// An empty list allows nothing.
pub fn origin_allowed(origins: &[String], origin: &str) -> bool {
    origins
        .iter()
        .any(|allowed| allowed.as_bytes() == origin.as_bytes())
}

/// The connect token a client offered in `Sec-WebSocket-Protocol`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketOffer<'a> {
    /// No connect token item.
    None,
    /// Exactly one well-formed canonical connect token (`wsct.<22-char-id>.<43-char-secret>`).
    One(&'a str),
    /// A malformed connect token, more than one token, or an unreadable header value.
    Invalid,
}

fn offered_items(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers
        .get_all(SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|item| !item.is_empty())
}

fn b64url_value(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'-' => Some(62),
        b'_' => Some(63),
        _ => None,
    }
}

fn is_canonical_b64url(segment: &[u8], trailing_mask: u8) -> bool {
    let Some((&last, prefix)) = segment.split_last() else {
        return false;
    };
    prefix.iter().all(|&byte| b64url_value(byte).is_some())
        && b64url_value(last).is_some_and(|value| (value & trailing_mask) == 0)
}

fn well_formed_ticket(ticket: &str) -> bool {
    let bytes = ticket.as_bytes();
    let dot_index = TICKET_PREFIX.len() + TICKET_ID_CHARS;
    bytes.len() == TICKET_CHARS
        && bytes.starts_with(TICKET_PREFIX.as_bytes())
        && bytes[dot_index] == b'.'
        && is_canonical_b64url(&bytes[TICKET_PREFIX.len()..dot_index], 0x0f)
        && is_canonical_b64url(&bytes[dot_index + 1..], 0x03)
}

/// Parse every `Sec-WebSocket-Protocol` value into a ticket offer and the selected protocol.
///
/// The selected protocol is the first entry of `protocols`, in server order, that the client
/// offered with an exact, case-sensitive match. A ticket item is never selected.
pub fn parse_offer<'a>(
    headers: &'a HeaderMap,
    protocols: &[String],
) -> (TicketOffer<'a>, Option<&'a str>) {
    let unreadable = headers
        .get_all(SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .any(|value| value.to_str().is_err());
    let mut offer = if unreadable {
        TicketOffer::Invalid
    } else {
        TicketOffer::None
    };
    for ticket in offered_items(headers).filter(|item| item.starts_with(TICKET_PREFIX)) {
        offer = match offer {
            TicketOffer::None if well_formed_ticket(ticket) => TicketOffer::One(ticket),
            _ => TicketOffer::Invalid,
        };
    }
    let selected = protocols
        .iter()
        .filter(|protocol| !protocol.starts_with(TICKET_PREFIX))
        .find_map(|protocol| {
            offered_items(headers).find(|item| item.as_bytes() == protocol.as_bytes())
        });
    (offer, selected)
}

/// SHA-256 of the full ASCII connect token (`wsct.<id>.<secret>`), the key of its grant.
pub fn ticket_digest(ticket: &str) -> [u8; GRANT_DIGEST_BYTES] {
    Sha256::digest(ticket.as_bytes()).into()
}

/// Operation tag of [`RealtimeOp::Open`].
const OP_OPEN: u8 = 1;
/// Operation tag of [`RealtimeOp::Frame`].
const OP_FRAME: u8 = 2;
/// Operation tag of [`RealtimeOp::Recheck`].
const OP_RECHECK: u8 = 3;
/// Operation tag of [`RealtimeOp::Close`].
const OP_CLOSE: u8 = 4;

const REPLY_SEND: u8 = 1;
const REPLY_PUBLISH: u8 = 2;
const REPLY_TOPIC: u8 = 3;
const REPLY_EXPIRY: u8 = 4;

const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const FRAME_TIMEOUT: Duration = Duration::from_secs(30);
const RECHECK_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
const SOCKET_QUEUE_DEPTH: usize = 64;

const CLOSE_POLICY: u16 = 1008;
const CLOSE_UNSUPPORTED: u16 = 1003;
const CLOSE_INVALID_PAYLOAD: u16 = 1007;
const CLOSE_RESTART: u16 = 1012;
const CLOSE_INTERNAL: u16 = 1011;
const CLOSE_TRY_AGAIN: u16 = 1013;
const CLOSE_GOING_AWAY: u16 = 1001;
const CLOSE_ABNORMAL: u16 = 1006;

/// One realtime operation the ingress sends to Python under `REALTIME_HANDLER_ID`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RealtimeOp<'a> {
    /// A new connection passed the handshake checks.
    Open {
        conn_id: u64,
        client_ip: &'a str,
        origin: Option<&'a str>,
        session: &'a [u8],
    },
    /// A binary frame from the client.
    Frame { conn_id: u64, payload: &'a [u8] },
    /// The recheck interval elapsed.
    Recheck { conn_id: u64 },
    /// The connection ended with `code`.
    Close { conn_id: u64, code: u16 },
}

impl RealtimeOp<'_> {
    /// Encode the operation body; integers are little-endian.
    ///
    /// The client IP is clamped to 255 bytes, and the origin and session to `u16::MAX` bytes.
    pub fn encode(&self) -> Bytes {
        match *self {
            Self::Open {
                conn_id,
                client_ip,
                origin,
                session,
            } => {
                let ip = &client_ip.as_bytes()[..client_ip.len().min(usize::from(u8::MAX))];
                let origin = origin.unwrap_or("").as_bytes();
                let origin = &origin[..origin.len().min(usize::from(u16::MAX))];
                let session = &session[..session.len().min(usize::from(u16::MAX))];
                let mut out =
                    Vec::with_capacity(1 + 8 + 1 + ip.len() + 2 + origin.len() + 2 + session.len());
                out.push(OP_OPEN);
                out.extend_from_slice(&conn_id.to_le_bytes());
                out.push(ip.len() as u8);
                out.extend_from_slice(ip);
                out.extend_from_slice(&(origin.len() as u16).to_le_bytes());
                out.extend_from_slice(origin);
                out.extend_from_slice(&(session.len() as u16).to_le_bytes());
                out.extend_from_slice(session);
                Bytes::from(out)
            }
            Self::Frame { conn_id, payload } => {
                let mut out = Vec::with_capacity(1 + 8 + payload.len());
                out.push(OP_FRAME);
                out.extend_from_slice(&conn_id.to_le_bytes());
                out.extend_from_slice(payload);
                Bytes::from(out)
            }
            Self::Recheck { conn_id } => {
                let mut out = Vec::with_capacity(9);
                out.push(OP_RECHECK);
                out.extend_from_slice(&conn_id.to_le_bytes());
                Bytes::from(out)
            }
            Self::Close { conn_id, code } => {
                let mut out = Vec::with_capacity(11);
                out.push(OP_CLOSE);
                out.extend_from_slice(&conn_id.to_le_bytes());
                out.extend_from_slice(&code.to_le_bytes());
                Bytes::from(out)
            }
        }
    }
}

/// One record of an operation reply body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyRecord {
    /// Send these bytes to this socket as one binary message.
    Send(Bytes),
    /// Publish these bytes on the connection's room topic.
    Publish(Bytes),
    /// The room topic of an accepted `open`.
    Topic(String),
    /// Session expiry of an accepted `open`, in Unix milliseconds.
    Expiry(u64),
}

/// Decode reply records `[kind u8][len u32][bytes]`.
///
/// `Send` and `Publish` payloads are slices of `body`, not copies. A truncated record, a
/// non-UTF-8 topic, an expiry that is not 8 bytes, or an unknown kind returns `None`.
pub fn decode_reply(body: &Bytes) -> Option<Vec<ReplyRecord>> {
    let mut records = Vec::new();
    let mut offset = 0usize;
    while offset < body.len() {
        let header = body.get(offset..offset + 5)?;
        let kind = header[0];
        let len = u32::from_le_bytes(header[1..5].try_into().ok()?) as usize;
        let start = offset + 5;
        let end = start.checked_add(len)?;
        let value = body.get(start..end)?;
        records.push(match kind {
            REPLY_SEND => ReplyRecord::Send(body.slice(start..end)),
            REPLY_PUBLISH => ReplyRecord::Publish(body.slice(start..end)),
            REPLY_TOPIC => ReplyRecord::Topic(std::str::from_utf8(value).ok()?.to_owned()),
            REPLY_EXPIRY => ReplyRecord::Expiry(u64::from_le_bytes(value.try_into().ok()?)),
            _ => return None,
        });
        offset = end;
    }
    Some(records)
}

/// Why an operation produced no reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpError {
    /// No worker accepted the operation, or the worker dropped it.
    Unavailable,
    /// The worker did not reply within the operation timeout.
    Timeout,
}

/// Home worker of a topic: every socket of `{prefix}/{topic}` reaches the same SHM worker.
pub fn home_worker(prefix: &str, topic: &str, worker_count: usize) -> usize {
    let pb = prefix.as_bytes();
    let tb = topic.as_bytes();
    let needed = pb.len() + 1 + tb.len();
    let hash = if needed <= 256 {
        let mut stack = [0u8; 256];
        stack[..pb.len()].copy_from_slice(pb);
        stack[pb.len()] = b'/';
        stack[pb.len() + 1..needed].copy_from_slice(tb);
        vertebra_core::broker::stable_hash64(&stack[..needed])
    } else {
        let mut heap = Vec::with_capacity(needed);
        heap.extend_from_slice(pb);
        heap.push(b'/');
        heap.extend_from_slice(tb);
        vertebra_core::broker::stable_hash64(&heap)
    };
    (hash % worker_count.max(1) as u64) as usize
}

/// Send one realtime operation to Python and await its reply.
///
/// `home` selects the SHM worker; the bridge and direct backends ignore it.
pub(crate) async fn dispatch_op(
    state: &Arc<ServerState>,
    path: &PathAndQuery,
    headers_mp: Bytes,
    body: Bytes,
    home: Option<usize>,
    timeout: Duration,
) -> Result<PendingResponse, OpError> {
    let (reply, reply_rx) = oneshot::channel();
    let pending = PendingRequest {
        handler_id: REALTIME_HANDLER_ID,
        method_tag: 0,
        http_version_tag: 1,
        flags: vertebra_core::protocol::flags::NONE,
        path_and_query: path.clone(),
        headers_mp,
        body,
        path_params: bytes::Bytes::new(),
        peer_addr: None,
        custom_method: Bytes::new(),
        reply,
    };
    let mut guard = match state.dispatcher.backend() {
        DispatchBackend::Bridge(corr) => {
            let cid = corr.dispatch_single(pending).ok_or(OpError::Unavailable)?;
            Some(CorrelationCancelGuard::bridge(corr, cid))
        }
        DispatchBackend::Direct(_) => {
            let mut requests = vec![pending];
            if state.dispatcher.dispatch_requests(&mut requests) == 0 {
                return Err(OpError::Unavailable);
            }
            None
        }
        DispatchBackend::Shm(shm) => {
            let cid = shm
                .dispatch_to_worker(home.unwrap_or(0), pending)
                .map_err(|_| OpError::Unavailable)?;
            Some(CorrelationCancelGuard::shm(shm, cid))
        }
    };
    match tokio::time::timeout(timeout, reply_rx).await {
        Ok(Ok(response)) => {
            if let Some(guard) = guard.as_mut() {
                guard.disarm();
            }
            Ok(response)
        }
        Ok(Err(_)) => Err(OpError::Unavailable),
        Err(_) => Err(OpError::Timeout),
    }
}

fn backpressure_rejection(
    reason: crate::backpressure::RejectionReason,
    overload_status: Option<u16>,
) -> HttpResponse {
    let status = StatusCode::from_u16(reason.status_with_override(overload_status))
        .unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
    Response::builder()
        .status(status)
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .header(header::RETRY_AFTER, HeaderValue::from_static("1"))
        .body(full_body(Bytes::new()))
        .unwrap_or_else(|_| rejection(status))
}

fn rejection(status: StatusCode) -> HttpResponse {
    Response::builder()
        .status(status)
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .body(full_body(Bytes::new()))
        .unwrap_or_else(|_| {
            let mut response = Response::new(full_body(Bytes::new()));
            *response.status_mut() = status;
            response
        })
}

fn has_bearer_authorization(headers: &HeaderMap) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.get(..7))
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("bearer "))
}

/// Request headers forwarded to Python with `open`.
///
/// `Sec-WebSocket-Protocol` never leaves the ingress. The ticket path also drops
/// `Authorization` and `Cookie`; the socket-credential path keeps `Cookie` only when the mount
/// accepts cookie credentials and the request carries an `Origin`.
fn open_headers(headers: &HeaderMap, ticket: bool, keep_cookie: bool) -> Bytes {
    Bytes::from(vertebra_core::transport::encode_headers_compact_iter(
        headers.iter().filter_map(|(name, value)| {
            let dropped = *name == header::SEC_WEBSOCKET_PROTOCOL
                || (ticket && *name == header::AUTHORIZATION)
                || (*name == header::COOKIE && (ticket || !keep_cookie));
            (!dropped).then(|| (name.as_str().as_bytes(), value.as_bytes()))
        }),
    ))
}

/// Where realtime operations for one connection go.
struct RealtimeChannel {
    state: Arc<ServerState>,
    path: PathAndQuery,
    conn_id: u64,
    home: Option<usize>,
}

impl RealtimeChannel {
    async fn send(
        &self,
        op: RealtimeOp<'_>,
        timeout: Duration,
    ) -> Result<PendingResponse, OpError> {
        dispatch_op(
            &self.state,
            &self.path,
            Bytes::new(),
            op.encode(),
            self.home,
            timeout,
        )
        .await
    }

    async fn close(&self, code: u16) {
        let _ = self
            .send(
                RealtimeOp::Close {
                    conn_id: self.conn_id,
                    code,
                },
                CLOSE_TIMEOUT,
            )
            .await;
    }
}

/// The checked `open` reply.
struct OpenAccept {
    room_topic: String,
    expires_at_ms: u64,
    sends: Vec<Bytes>,
}

fn accept_open(response: &PendingResponse) -> Result<OpenAccept, StatusCode> {
    match response.status {
        200 => {}
        401 => return Err(StatusCode::UNAUTHORIZED),
        403 => return Err(StatusCode::FORBIDDEN),
        _ => return Err(StatusCode::BAD_GATEWAY),
    }
    let records = decode_reply(&response.body).ok_or(StatusCode::BAD_GATEWAY)?;
    let mut room_topic = None;
    let mut expires_at_ms = None;
    let mut sends = Vec::new();
    for record in records {
        match record {
            ReplyRecord::Send(payload) => sends.push(payload),
            ReplyRecord::Topic(topic) if room_topic.is_none() && is_private_topic(&topic) => {
                room_topic = Some(topic);
            }
            ReplyRecord::Expiry(at) if expires_at_ms.is_none() => expires_at_ms = Some(at),
            ReplyRecord::Topic(_) | ReplyRecord::Expiry(_) | ReplyRecord::Publish(_) => {
                return Err(StatusCode::BAD_GATEWAY);
            }
        }
    }
    match (room_topic, expires_at_ms) {
        (Some(room_topic), Some(expires_at_ms)) => Ok(OpenAccept {
            room_topic,
            expires_at_ms,
            sends,
        }),
        _ => Err(StatusCode::BAD_GATEWAY),
    }
}

/// The outcome of [`admit_upgrade`] for an admitted upgrade.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct AdmittedUpgrade<'a> {
    /// The single allowed `Origin`, when the request carried one.
    pub origin: Option<&'a str>,
    /// The application subprotocol selected in server order.
    pub selected: Option<&'a str>,
    /// The session bytes of the spent grant on the ticket path.
    pub session: Option<Vec<u8>>,
}

/// Run the transport, origin, ticket offer, grant, and socket-credential checks, in that order.
///
/// The ticket path consumes the grant before comparing its bindings, so a mismatch spends the
/// ticket. Each rejection returns the HTTP status the ingress answers with.
pub(crate) fn admit_upgrade<'a>(
    config: &'a RealtimeMountConfig,
    headers: &'a HeaderMap,
    topic: &str,
    secure: bool,
    bind_is_loopback: bool,
    grants: &GrantStore,
    now_ms: u64,
) -> Result<AdmittedUpgrade<'a>, StatusCode> {
    if !(secure || (config.allow_insecure_loopback && bind_is_loopback)) {
        return Err(StatusCode::FORBIDDEN);
    }
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let origin = match (origins.next(), origins.next()) {
        (None, _) => None,
        (Some(value), None) => match value.to_str() {
            Ok(origin) if origin_allowed(&config.origins, origin) => Some(origin),
            _ => return Err(StatusCode::FORBIDDEN),
        },
        (Some(_), Some(_)) => return Err(StatusCode::FORBIDDEN),
    };
    let (offer, selected) = parse_offer(headers, &config.protocols);
    let session = match offer {
        TicketOffer::Invalid => return Err(StatusCode::FORBIDDEN),
        TicketOffer::One(ticket) => {
            let (Some(origin), Some(_)) = (origin, selected) else {
                return Err(StatusCode::FORBIDDEN);
            };
            let grant = grants
                .consume(
                    &ticket_digest(ticket),
                    &config.path_prefix,
                    &config.audience,
                    origin,
                    topic,
                    now_ms,
                )
                .ok_or(StatusCode::UNAUTHORIZED)?;
            Some(grant.session)
        }
        TicketOffer::None => {
            if !config.socket_credentials
                || (origin.is_none() && !has_bearer_authorization(headers))
            {
                return Err(StatusCode::UNAUTHORIZED);
            }
            None
        }
    };
    Ok(AdmittedUpgrade {
        origin,
        selected,
        session,
    })
}

/// Authorize and accept an upgrade to `{path_prefix}/{topic}` on an authorized realtime mount.
///
/// Rust checks the transport, origin, ticket, and session expiry, then asks Python to open the
/// connection once. On success the ingress answers 101 and drives the socket; Python is called
/// again only for client frames, rechecks, and the final close.
pub async fn handle_realtime_upgrade(
    parts: &http::request::Parts,
    on_upgrade: Option<OnUpgrade>,
    peer_ip: IpAddr,
    secure: bool,
    mount: &RealtimeMount,
    topic: &str,
    state: &Arc<ServerState>,
) -> HttpResponse {
    let Some(realtime) = state.realtime.as_ref() else {
        return rejection(StatusCode::NOT_FOUND);
    };
    let config = &mount.config;
    let headers = &parts.headers;
    let is_h2_connect =
        is_h2_websocket_connect_parts(&parts.method, parts.version, headers, &parts.extensions);
    if !is_h2_connect && !is_websocket_upgrade_parts(&parts.method, parts.version, headers) {
        return rejection(StatusCode::BAD_REQUEST);
    }
    let sec_key = if is_h2_connect {
        ""
    } else {
        match headers
            .get(header::SEC_WEBSOCKET_KEY)
            .and_then(|value| value.to_str().ok())
            .filter(|key| !key.is_empty())
        {
            Some(key) => key,
            None => return rejection(StatusCode::BAD_REQUEST),
        }
    };
    let Some(on_upgrade) = on_upgrade else {
        return rejection(StatusCode::UPGRADE_REQUIRED);
    };
    let bind_is_loopback = state.config.bind.ip().is_loopback();
    let AdmittedUpgrade {
        origin,
        selected,
        session,
    } = match admit_upgrade(
        config,
        headers,
        topic,
        secure,
        bind_is_loopback,
        &realtime.grants,
        unix_now_ms(),
    ) {
        Ok(admitted) => admitted,
        Err(status) => return rejection(status),
    };

    let req_path = vertebra_core::router::collapse_repeated_slashes(parts.uri.path());
    let handshake_permit = if let Some(controller) = state.dispatcher.backpressure() {
        match controller.try_acquire_for_path(req_path.as_ref()).await {
            Ok(permit) => Some(permit),
            Err(reason) => return backpressure_rejection(reason, controller.overload_status()),
        }
    } else {
        None
    };
    let stream_guard = if let Some(controller) = state.dispatcher.backpressure() {
        match controller.acquire_stream() {
            Ok(guard) => Some(guard),
            Err(reason) => return backpressure_rejection(reason, controller.overload_status()),
        }
    } else {
        None
    };

    let Ok(path) = PathAndQuery::try_from(parts.uri.path()) else {
        return rejection(StatusCode::BAD_REQUEST);
    };
    let home = match state.dispatcher.backend() {
        DispatchBackend::Shm(shm) => {
            Some(home_worker(&config.path_prefix, topic, shm.worker_count()))
        }
        DispatchBackend::Bridge(_) | DispatchBackend::Direct(_) => None,
    };
    let channel = RealtimeChannel {
        state: Arc::clone(state),
        path,
        conn_id: realtime.next_conn_id(),
        home,
    };
    let client_ip = peer_ip.to_string();
    let open = RealtimeOp::Open {
        conn_id: channel.conn_id,
        client_ip: &client_ip,
        origin,
        session: session.as_deref().unwrap_or_default(),
    };
    let keep_cookie = config.cookie_credentials && origin.is_some();
    let reply = dispatch_op(
        state,
        &channel.path,
        open_headers(headers, session.is_some(), keep_cookie),
        open.encode(),
        channel.home,
        OPEN_TIMEOUT,
    )
    .await;
    drop(session);
    let accepted = match reply {
        Ok(response) => accept_open(&response),
        Err(OpError::Unavailable) => Err(StatusCode::SERVICE_UNAVAILABLE),
        Err(OpError::Timeout) => Err(StatusCode::GATEWAY_TIMEOUT),
    };
    let accepted = match accepted {
        Ok(accepted) if accepted.expires_at_ms > unix_now_ms() => {
            if let Some(permit) = handshake_permit {
                permit.record_success();
            }
            accepted
        }
        Ok(_) => {
            if let Some(permit) = handshake_permit {
                permit.record_success();
            }
            channel.close(CLOSE_POLICY).await;
            return rejection(StatusCode::UNAUTHORIZED);
        }
        Err(status) => {
            if let Some(permit) = handshake_permit {
                if status.is_server_error() {
                    permit.record_failure();
                } else {
                    permit.record_success();
                }
            }
            if status == StatusCode::BAD_GATEWAY {
                channel.close(CLOSE_POLICY).await;
            }
            return rejection(status);
        }
    };

    let room_rx = state.pubsub_broker.subscribe_raw(&accepted.room_topic);
    let subprotocol = selected.map(str::to_owned);
    let accept = WebSocketHandshakeDecision::Accept {
        subprotocol: subprotocol.clone(),
        headers: Vec::new(),
    };
    let response = if is_h2_connect {
        build_h2_handshake_response(accept)
    } else {
        build_handshake_response(sec_key, false, accept)
    }
    .map(ResponseBody::Full);

    let recheck = mount.recheck;
    tokio::spawn(async move {
        let _stream_guard = stream_guard;
        let upgraded = match on_upgrade.await {
            Ok(upgraded) => upgraded,
            Err(err) => {
                debug!(path = %channel.path, error = %err, "realtime upgrade failed");
                channel.close(CLOSE_ABNORMAL).await;
                return;
            }
        };
        let ws_config = WsConfig {
            enable_permessage_deflate: false,
            ..channel.state.ws_config.clone()
        };
        let ws_stream = WebSocketStream::from_raw_socket(
            TokioIo::new(upgraded),
            Role::Server,
            Some(ws_config.to_tungstenite_config()),
        )
        .await;
        let (incoming_tx, incoming_rx) = mpsc::channel::<WsIncoming>(SOCKET_QUEUE_DEPTH);
        let (outgoing_tx, outgoing_rx) = mpsc::channel::<WsOutgoing>(SOCKET_QUEUE_DEPTH);
        let driver = tokio::spawn(run_ws_connection(
            ws_stream,
            channel.path.path().to_owned(),
            subprotocol,
            ws_config,
            Arc::clone(&channel.state.ws_registry),
            incoming_tx,
            outgoing_rx,
        ));
        let code = run_realtime_connection(
            &channel,
            accepted,
            recheck,
            room_rx,
            incoming_rx,
            &outgoing_tx,
        )
        .await;
        channel.close(code).await;
        drop(outgoing_tx);
        let _ = driver.await;
    });

    response
}

/// Drive one accepted connection until it ends, and return the close code to report to Python.
async fn run_realtime_connection(
    channel: &RealtimeChannel,
    accepted: OpenAccept,
    recheck: Duration,
    mut room_rx: broadcast::Receiver<Bytes>,
    mut incoming_rx: mpsc::Receiver<WsIncoming>,
    outgoing_tx: &mpsc::Sender<WsOutgoing>,
) -> u16 {
    let OpenAccept {
        room_topic,
        expires_at_ms,
        sends,
    } = accepted;
    let close = |code: u16| async move {
        let _ = outgoing_tx
            .send(WsOutgoing::Close(code, String::new()))
            .await;
        code
    };
    for payload in sends {
        if outgoing_tx
            .send(WsOutgoing::BinaryShared(payload))
            .await
            .is_err()
        {
            return CLOSE_ABNORMAL;
        }
    }
    let expiry = tokio::time::sleep_until(
        tokio::time::Instant::now()
            + Duration::from_millis(expires_at_ms.saturating_sub(unix_now_ms())),
    );
    tokio::pin!(expiry);
    let mut recheck_timer = tokio::time::interval(recheck);
    recheck_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    recheck_timer.tick().await;
    let conn_id = channel.conn_id;

    loop {
        tokio::select! {
            biased;
            () = &mut expiry => return close(CLOSE_POLICY).await,
            _ = recheck_timer.tick() => {
                match channel.send(RealtimeOp::Recheck { conn_id }, RECHECK_TIMEOUT).await {
                    Ok(response) if response.status == 204 => {}
                    Ok(response) if response.status == 410 => return close(CLOSE_RESTART).await,
                    Ok(_) | Err(_) => return close(CLOSE_POLICY).await,
                }
            }
            published = room_rx.recv() => match published {
                Ok(payload) => {
                    if outgoing_tx.send(WsOutgoing::BinaryShared(payload)).await.is_err() {
                        return CLOSE_ABNORMAL;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => return close(CLOSE_TRY_AGAIN).await,
                Err(broadcast::error::RecvError::Closed) => return close(CLOSE_GOING_AWAY).await,
            },
            incoming = incoming_rx.recv() => match incoming {
                Some(WsIncoming::Binary(payload)) => {
                    let reply = channel
                        .send(RealtimeOp::Frame { conn_id, payload: &payload }, FRAME_TIMEOUT)
                        .await;
                    let response = match reply {
                        Ok(response) if response.status == 200 => response,
                        Ok(response) if response.status == 400 => {
                            return close(CLOSE_INVALID_PAYLOAD).await;
                        }
                        Ok(response) if response.status == 410 => return close(CLOSE_RESTART).await,
                        Ok(_) | Err(_) => return close(CLOSE_INTERNAL).await,
                    };
                    let Some(records) = decode_reply(&response.body) else {
                        return close(CLOSE_INTERNAL).await;
                    };
                    for record in records {
                        match record {
                            ReplyRecord::Send(bytes) => {
                                if outgoing_tx.send(WsOutgoing::BinaryShared(bytes)).await.is_err() {
                                    return CLOSE_ABNORMAL;
                                }
                            }
                            ReplyRecord::Publish(bytes) => {
                                channel
                                    .state
                                    .pubsub_broker
                                    .publish_raw_only(&room_topic, bytes);
                            }
                            ReplyRecord::Topic(_) | ReplyRecord::Expiry(_) => {}
                        }
                    }
                }
                Some(WsIncoming::Text(_)) => return close(CLOSE_UNSUPPORTED).await,
                Some(WsIncoming::Close(code, _)) => return code,
                None => return CLOSE_ABNORMAL,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;
    use http::header::HeaderName;

    use super::*;

    const TICKET: &str = "wsct.AAECAwQFBgcICQoLDA0ODw.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";
    const OTHER_TICKET: &str =
        "wsct.AAAAAAAAAAAAAAAAAAAAAA.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const LIVE_STATE: &str = "vertebra.livestate.v1";

    fn grant(seed: u32, expires_at_ms: u64) -> GrantRecord {
        let mut digest = [0u8; GRANT_DIGEST_BYTES];
        digest[..4].copy_from_slice(&seed.to_le_bytes());
        GrantRecord {
            digest,
            mount: "/live".to_owned(),
            audience: "app".to_owned(),
            origin: "https://app.test".to_owned(),
            topic: "room-1".to_owned(),
            session: vec![seed as u8; 48],
            expires_at_ms,
            session_expires_at_ms: expires_at_ms + 3_600_000,
        }
    }

    fn consume(store: &GrantStore, record: &GrantRecord, topic: &str) -> Option<GrantRecord> {
        store.consume(
            &record.digest,
            &record.mount,
            &record.audience,
            &record.origin,
            topic,
            1_000,
        )
    }

    fn offer_headers(values: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(
                SEC_WEBSOCKET_PROTOCOL,
                HeaderValue::from_str(value).unwrap(),
            );
        }
        headers
    }

    fn protocols(names: &[&str]) -> Vec<String> {
        names.iter().map(|&name| name.to_owned()).collect()
    }

    #[test]
    fn local_table_is_one_shot_and_expires() {
        let table = LocalGrantTable::new(8);
        let record = grant(1, 2_000);
        assert!(table.is_empty());
        assert_eq!(table.put(record.clone(), 1_000), GrantPut::Stored);
        assert_eq!(table.put(record.clone(), 1_000), GrantPut::Duplicate);
        assert_eq!(table.len(), 1);
        assert_eq!(table.take(&record.digest, 1_000), Some(record.clone()));
        assert_eq!(table.take(&record.digest, 1_000), None);
        assert!(table.is_empty());

        assert_eq!(table.put(record.clone(), 1_000), GrantPut::Stored);
        assert_eq!(table.take(&record.digest, 2_000), None);
        assert_eq!(table.take(&record.digest, 1_000), None);
        assert!(table.is_empty());

        assert_eq!(table.put(grant(2, 1_000), 1_000), GrantPut::Full);
        let mut oversized = grant(3, 2_000);
        oversized.topic = "t".repeat(129);
        assert_eq!(table.put(oversized, 1_000), GrantPut::Full);
        assert!(table.is_empty());
    }

    #[test]
    fn local_table_refuses_at_capacity_and_reclaims_expired() {
        let table = LocalGrantTable::new(3);
        assert_eq!(table.put(grant(1, 1_500), 1_000), GrantPut::Stored);
        assert_eq!(table.put(grant(2, 2_000), 1_000), GrantPut::Stored);
        assert_eq!(table.put(grant(3, 3_000), 1_000), GrantPut::Stored);
        assert_eq!(table.put(grant(4, 3_000), 1_000), GrantPut::Full);
        assert_eq!(table.put(grant(3, 3_000), 1_000), GrantPut::Duplicate);
        assert_eq!(table.len(), 3);

        assert_eq!(table.put(grant(4, 3_000), 2_000), GrantPut::Stored);
        assert_eq!(table.len(), 2);
        assert_eq!(table.take(&grant(1, 0).digest, 2_000), None);
        assert_eq!(table.take(&grant(2, 0).digest, 2_000), None);
        assert_eq!(
            table.take(&grant(3, 0).digest, 2_000),
            Some(grant(3, 3_000))
        );
        assert_eq!(
            table.take(&grant(4, 0).digest, 2_000),
            Some(grant(4, 3_000))
        );

        let closed = LocalGrantTable::new(0);
        assert_eq!(closed.put(grant(5, 3_000), 1_000), GrantPut::Full);
    }

    #[test]
    fn consume_spends_grant_on_binding_mismatch() {
        type Rebind = fn(&mut GrantRecord);
        let rebinds: [Rebind; 4] = [
            |asked| asked.mount = "/other".to_owned(),
            |asked| asked.audience = "App".to_owned(),
            |asked| asked.origin = "https://APP.test".to_owned(),
            |asked| asked.topic = "room-2".to_owned(),
        ];
        let store = GrantStore::Local(LocalGrantTable::new(8));
        for (seed, rebind) in rebinds.into_iter().enumerate() {
            let record = grant(seed as u32, 2_000);
            let mut asked = record.clone();
            rebind(&mut asked);
            assert_eq!(store.put(record.clone(), 1_000), GrantPut::Stored);
            assert_eq!(
                store.consume(
                    &asked.digest,
                    &asked.mount,
                    &asked.audience,
                    &asked.origin,
                    &asked.topic,
                    1_000,
                ),
                None
            );
            assert_eq!(consume(&store, &record, &record.topic), None);
        }

        let record = grant(9, 2_000);
        assert_eq!(store.put(record.clone(), 1_000), GrantPut::Stored);
        assert_eq!(
            consume(&store, &record, &record.topic),
            Some(record.clone())
        );
        assert_eq!(consume(&store, &record, &record.topic), None);
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn shared_store_consumes_grant_put_by_second_handle() {
        use vertebra_core::util::unix_now_ms;

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.subsec_nanos());
        let name = format!("test-rtg-h-{:x}-{nanos:x}", std::process::id());
        let owner = SharedGrantTable::create(&name, 16).unwrap();
        let worker = GrantStore::Shared(SharedGrantTable::open(&owner.env_value()).unwrap());
        let ingress = GrantStore::Shared(owner);

        let now = unix_now_ms();
        let mut record = grant(1, now + 60_000);
        record.session = (0..2_000).map(|i| (i % 251) as u8).collect();
        let mut wrong_topic = grant(2, now + 60_000);
        wrong_topic.digest[31] = 7;
        assert_eq!(worker.put(record.clone(), now), GrantPut::Stored);
        assert_eq!(worker.put(record.clone(), now), GrantPut::Duplicate);
        assert_eq!(worker.put(wrong_topic.clone(), now), GrantPut::Stored);

        let spend = |store: &GrantStore, asked: &GrantRecord, topic: &str| {
            store.consume(
                &asked.digest,
                &asked.mount,
                &asked.audience,
                &asked.origin,
                topic,
                now,
            )
        };
        assert_eq!(spend(&ingress, &record, "room-1"), Some(record.clone()));
        assert_eq!(spend(&ingress, &record, "room-1"), None);
        assert_eq!(spend(&worker, &record, "room-1"), None);
        assert_eq!(spend(&ingress, &wrong_topic, "room-2"), None);
        assert_eq!(spend(&ingress, &wrong_topic, "room-1"), None);

        drop(worker);
        let GrantStore::Shared(owner) = ingress else {
            unreachable!("ingress store is shared");
        };
        assert!(owner.unlink());
    }

    #[test]
    fn parse_offer_cases() {
        let ticket_item = TICKET.to_owned();
        let other_ticket = OTHER_TICKET.to_owned();
        let short_ticket = TICKET[..TICKET_CHARS - 1].to_owned();
        let long_ticket = format!("{TICKET}A");
        let padded_ticket = format!("{}=", &TICKET[..TICKET_CHARS - 1]);
        let double_prefixed = format!("{TICKET_PREFIX}{TICKET}");
        let wrong_dot = format!(
            "{}{}.{}{}",
            TICKET_PREFIX,
            &TICKET[5..26],
            &TICKET[26..27],
            &TICKET[28..]
        );
        let missing_dot = format!("{}{}{}A", TICKET_PREFIX, &TICKET[5..27], &TICKET[28..]);
        let bad_char = format!("{}+", &TICKET[..TICKET_CHARS - 1]);
        let non_canonical_id = format!("{}z.{}", &TICKET[..26], &TICKET[28..]);
        let non_canonical_secret = format!("{}z", &TICKET[..TICKET_CHARS - 1]);
        let uppercase_prefix = format!("WSCT.{}", &TICKET[TICKET_PREFIX.len()..]);
        let non_wsct_ticket = format!("legacy.ticket.{}", &TICKET[28..]);
        let server = protocols(&["app.v2", LIVE_STATE]);

        let cases: Vec<(&str, Vec<String>, TicketOffer<'_>, Option<&str>)> = vec![
            (
                "protocol then ticket",
                vec![format!("{LIVE_STATE}, {ticket_item}")],
                TicketOffer::One(TICKET),
                Some(LIVE_STATE),
            ),
            (
                "ticket then protocol",
                vec![format!("{ticket_item},{LIVE_STATE}")],
                TicketOffer::One(TICKET),
                Some(LIVE_STATE),
            ),
            (
                "two tickets",
                vec![format!("{ticket_item}, {LIVE_STATE}, {other_ticket}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "the same ticket twice",
                vec![format!("{ticket_item}, {ticket_item}")],
                TicketOffer::Invalid,
                None,
            ),
            (
                "70 characters",
                vec![format!("{LIVE_STATE}, {short_ticket}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "72 characters",
                vec![long_ticket],
                TicketOffer::Invalid,
                None,
            ),
            (
                "padding character",
                vec![padded_ticket],
                TicketOffer::Invalid,
                None,
            ),
            (
                "double prefix",
                vec![format!("{LIVE_STATE}, {double_prefixed}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "wrong dot placement",
                vec![format!("{LIVE_STATE}, {wrong_dot}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "missing inner dot",
                vec![format!("{LIVE_STATE}, {missing_dot}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "non-base64url character",
                vec![format!("{LIVE_STATE}, {bad_char}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "non-canonical id trailing bits",
                vec![format!("{LIVE_STATE}, {non_canonical_id}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "non-canonical secret trailing bits",
                vec![format!("{LIVE_STATE}, {non_canonical_secret}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "bare prefix",
                vec![TICKET_PREFIX.to_owned()],
                TicketOffer::Invalid,
                None,
            ),
            (
                "malformed ticket before a well-formed one",
                vec![format!("{short_ticket}, {ticket_item}")],
                TicketOffer::Invalid,
                None,
            ),
            (
                "application protocols in server order",
                vec![format!("{LIVE_STATE}, app.v2, unknown")],
                TicketOffer::None,
                Some("app.v2"),
            ),
            (
                "split across two header lines",
                vec![LIVE_STATE.to_owned(), ticket_item.clone()],
                TicketOffer::One(TICKET),
                Some(LIVE_STATE),
            ),
            (
                "protocol on the second header line",
                vec!["unknown".to_owned(), format!(" app.v2 ,{LIVE_STATE}")],
                TicketOffer::None,
                Some("app.v2"),
            ),
            (
                "case differs",
                vec!["Vertebra.LiveState.v1".to_owned()],
                TicketOffer::None,
                None,
            ),
            (
                "ticket prefix case differs",
                vec![uppercase_prefix],
                TicketOffer::None,
                None,
            ),
            (
                "non-wsct prefix ignored as non-ticket",
                vec![format!("{LIVE_STATE}, {non_wsct_ticket}")],
                TicketOffer::None,
                Some(LIVE_STATE),
            ),
            (
                "empty items",
                vec![" , ,".to_owned()],
                TicketOffer::None,
                None,
            ),
            ("no header", Vec::new(), TicketOffer::None, None),
        ];
        for (name, values, offer, selected) in cases {
            let values: Vec<&str> = values.iter().map(String::as_str).collect();
            let headers = offer_headers(&values);
            assert_eq!(parse_offer(&headers, &server), (offer, selected), "{name}");
        }

        let headers = offer_headers(&[&format!("{LIVE_STATE}, {ticket_item}")]);
        assert_eq!(parse_offer(&headers, &[]), (TicketOffer::One(TICKET), None));
        assert_eq!(
            parse_offer(&headers, std::slice::from_ref(&ticket_item)),
            (TicketOffer::One(TICKET), None)
        );
        assert_eq!(
            parse_offer(&headers, &[ticket_item, LIVE_STATE.to_owned()]),
            (TicketOffer::One(TICKET), Some(LIVE_STATE))
        );

        let mut unreadable = offer_headers(&[LIVE_STATE]);
        unreadable.append(
            HeaderName::from_static("sec-websocket-protocol"),
            HeaderValue::from_bytes(b"caf\xc3\xa9").unwrap(),
        );
        assert_eq!(
            parse_offer(&unreadable, &server),
            (TicketOffer::Invalid, Some(LIVE_STATE))
        );
    }

    #[test]
    fn topic_and_origin_validation() {
        let longest = "a".repeat(128);
        let too_long = "a".repeat(129);
        let topics: [(&str, bool); 14] = [
            ("room-1", true),
            ("_private", true),
            ("9", true),
            ("Org:team.room-1_x", true),
            (&longest, true),
            (&too_long, false),
            ("", false),
            ("a/b", false),
            (".hidden", false),
            (":room", false),
            ("-room", false),
            ("room 1", false),
            ("r\u{f6}om", false),
            ("\u{0}rt:room", false),
        ];
        for (topic, expected) in topics {
            assert_eq!(valid_topic(topic), expected, "{topic:?}");
        }

        let origins = protocols(&["https://app.test", "http://127.0.0.1:8000"]);
        let asked: [(&str, bool); 7] = [
            ("https://app.test", true),
            ("http://127.0.0.1:8000", true),
            ("https://APP.test", false),
            ("https://app.test/", false),
            (" https://app.test", false),
            ("https://app.test.evil.example", false),
            ("", false),
        ];
        for (origin, expected) in asked {
            assert_eq!(origin_allowed(&origins, origin), expected, "{origin:?}");
        }
        assert!(!origin_allowed(&[], "https://app.test"));
        assert!(!origin_allowed(&protocols(&["*"]), "https://app.test"));
    }

    #[test]
    fn digest_matches_python() {
        let hex: String = ticket_digest(TICKET)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(TICKET.len(), TICKET_CHARS);
        assert_eq!(
            hex,
            "955fa21afc663685f161e89a1c22c6fea68e3f3ee6f93188aada2fdba0973993"
        );
    }

    #[test]
    #[ignore = "timing loop; run with --release -- --ignored --nocapture"]
    fn local_table_put_cost() {
        const CAPACITY: u32 = 4096;
        const REFUSALS: u32 = 200_000;
        let table = LocalGrantTable::new(CAPACITY);
        for seed in 0..CAPACITY {
            assert_eq!(
                table.put(grant(seed, 600_000 + u64::from(seed)), 1_000),
                GrantPut::Stored
            );
        }
        let refused: Vec<GrantRecord> = (CAPACITY..CAPACITY + REFUSALS)
            .map(|seed| grant(seed, 600_000))
            .collect();
        let started = std::time::Instant::now();
        for record in refused {
            assert_eq!(table.put(record, 1_000), GrantPut::Full);
        }
        let per_put_ns = started.elapsed().as_nanos() as f64 / f64::from(REFUSALS);
        println!("local_table_put_cost: {per_put_ns:.0} ns per refused put at {CAPACITY} entries");
        assert_eq!(table.len(), CAPACITY as usize);
        assert!(per_put_ns < 2_000.0, "{per_put_ns:.0} ns per refused put");
    }
    fn mount_config(prefix: &str, max_pending: u32) -> RealtimeMountConfig {
        RealtimeMountConfig {
            path_prefix: prefix.to_owned(),
            audience: "app".to_owned(),
            origins: protocols(&["https://app.test"]),
            protocols: protocols(&[LIVE_STATE]),
            recheck_ms: 1_000,
            max_pending,
            ..RealtimeMountConfig::default()
        }
    }

    #[test]
    fn match_mount_selects_longest_prefix_and_validates_topic() {
        let ingress = RealtimeIngress::new(
            &[mount_config("/live", 4), mount_config("/live/doc", 4)],
            Arc::new(GrantStore::Local(LocalGrantTable::new(8))),
        );
        let matched = |path: &'static str| {
            ingress
                .match_mount(path)
                .map(|(mount, topic)| (mount.config.path_prefix.as_str(), topic))
        };
        assert_eq!(matched("/live/doc"), Some(("/live", "doc")));
        assert_eq!(matched("/live/doc/room-1"), Some(("/live/doc", "room-1")));
        assert_eq!(matched("/live/a/b"), None);
        assert_eq!(matched("/live"), None);
        assert_eq!(matched("/live/"), None);
        assert_eq!(matched("/livex/doc"), None);
        assert_eq!(ingress.next_conn_id(), 1);
        assert_eq!(ingress.next_conn_id(), 2);
        assert_eq!(ingress.mounts[0].recheck, Duration::from_secs(1));
    }

    fn ticket_grant(ticket: &str, topic: &str) -> GrantRecord {
        GrantRecord {
            digest: ticket_digest(ticket),
            topic: topic.to_owned(),
            ..grant(0, 2_000)
        }
    }

    fn upgrade_headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for &(name, value) in pairs {
            headers.append(
                HeaderName::from_static(name),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        headers
    }

    fn ticket_offer() -> String {
        format!("{LIVE_STATE}, {TICKET}")
    }

    #[test]
    fn admit_upgrade_spends_grant_on_mismatch() {
        let config = mount_config("/live", 4);
        let store = GrantStore::Local(LocalGrantTable::new(4));
        assert_eq!(
            store.put(ticket_grant(TICKET, "room-1"), 1_000),
            GrantPut::Stored
        );
        let offer = ticket_offer();
        let headers = upgrade_headers(&[
            ("origin", "https://app.test"),
            ("sec-websocket-protocol", &offer),
        ]);
        assert_eq!(
            admit_upgrade(&config, &headers, "room-2", true, false, &store, 1_000),
            Err(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(
            admit_upgrade(&config, &headers, "room-1", true, false, &store, 1_000),
            Err(StatusCode::UNAUTHORIZED)
        );
    }

    fn hex_bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn admission_vectors() {
        let cases: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../tests/fixtures/realtime_admission.json"))
                .unwrap();
        assert!(cases.len() >= 16);
        for case in &cases {
            let name = case["name"].as_str().unwrap();
            let config: RealtimeMountConfig =
                serde_json::from_value(case["mount"].clone()).unwrap();
            let now_ms = case["now_ms"].as_u64().unwrap();
            let ingress = RealtimeIngress::new(
                std::slice::from_ref(&config),
                Arc::new(GrantStore::Local(LocalGrantTable::new(config.max_pending))),
            );
            for grant in case["grants"].as_array().unwrap() {
                let text = |key: &str| grant[key].as_str().unwrap().to_owned();
                let record = GrantRecord {
                    digest: ticket_digest(&text("ticket")),
                    mount: text("mount"),
                    audience: text("audience"),
                    origin: text("origin"),
                    topic: text("topic"),
                    session: hex_bytes(&text("session_hex")),
                    expires_at_ms: grant["expires_at_ms"].as_u64().unwrap(),
                    session_expires_at_ms: grant["session_expires_at_ms"].as_u64().unwrap(),
                };
                ingress.grants.put(record, now_ms);
            }
            let expect = &case["expect"];
            let matched = ingress.match_mount(case["path"].as_str().unwrap());
            if expect.get("match").and_then(serde_json::Value::as_bool) == Some(false) {
                assert!(matched.is_none(), "{name}: a mount matched");
                continue;
            }
            let (mount, topic) = matched.unwrap_or_else(|| panic!("{name}: no mount matched"));
            let mut headers = HeaderMap::new();
            for pair in case["headers"].as_array().unwrap() {
                headers.append(
                    HeaderName::from_bytes(pair[0].as_str().unwrap().as_bytes()).unwrap(),
                    HeaderValue::from_str(pair[1].as_str().unwrap()).unwrap(),
                );
            }
            let outcome = admit_upgrade(
                &mount.config,
                &headers,
                topic,
                case["secure"].as_bool().unwrap(),
                case["bind_is_loopback"].as_bool().unwrap(),
                &ingress.grants,
                now_ms,
            );
            if let Some(status) = expect.get("status").and_then(serde_json::Value::as_u64) {
                let status = StatusCode::from_u16(u16::try_from(status).unwrap()).unwrap();
                assert_eq!(outcome.map(|_| ()), Err(status), "{name}");
                continue;
            }
            let admitted =
                outcome.unwrap_or_else(|status| panic!("{name}: rejected with {status}"));
            let session_hex = admitted.session.map(|session| {
                session
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            });
            assert_eq!(topic, expect["topic"].as_str().unwrap(), "{name}");
            assert_eq!(admitted.origin, expect["origin"].as_str(), "{name}");
            assert_eq!(admitted.selected, expect["selected"].as_str(), "{name}");
            assert_eq!(
                session_hex.as_deref(),
                expect["session_hex"].as_str(),
                "{name}"
            );
        }
    }

    #[test]
    fn capacity_sums_and_saturates() {
        assert_eq!(RealtimeIngress::capacity(&[]), 0);
        assert_eq!(
            RealtimeIngress::capacity(&[mount_config("/a", 4096), mount_config("/b", 10)]),
            4106
        );
        assert_eq!(
            RealtimeIngress::capacity(&[mount_config("/a", u32::MAX), mount_config("/b", 2)]),
            u32::MAX
        );
    }
}
