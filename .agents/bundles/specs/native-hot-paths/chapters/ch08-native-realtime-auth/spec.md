---
type: Spec
flow_id: native-hot-paths
parent_flow: native-hot-paths
chapter_id: ch08-native-realtime-auth
title: Native realtime authorization
description: Run authorized LiveState WebSockets on the Vertebra ingress with an ingress-owned ticket store, per-connection Python authorization, and GIL-free fan-out, and fix the ASGI mount in place.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
has_chapters: false
depends_on_chapters: [ch01-protocol-naming]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: 4341f381
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T04:10:00Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 9
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirement R8 and shared contracts
  - id: realtime-auth
    resource: src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
    title: ASGI ticket route and room WebSocket endpoint
  - id: ws-mount
    resource: src/rs/vertebra-http/src/ws_mount.rs::run_ws_connection
    title: Rust WebSocket handshake and connection driver
  - id: ws-upgrade
    resource: src/rs/vertebra-http/src/response.rs::handle_ws_upgrade
    title: Rust pub/sub WebSocket upgrade and internal dispatch pattern
  - id: pubsub
    resource: src/rs/vertebra-http/src/pubsub.rs::PubSubBroker
    title: Rust pub/sub broker
  - id: topologies
    resource: .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
    title: Runtime topologies and Python embedding
  - id: live-state
    resource: .agents/bundles/knowledge/domains/framework/live-state.md
    title: Live state synchronization
tags: [realtime, websocket, rust-boundary, authorization, live-state, performance]
---
# Native realtime authorization

<!-- truth: start -->
- `App.mount(prefix, LiveStateTicketMount(...))` serves authorized room WebSockets on the Vertebra ingress in the `Embedded` single-process and `Shm` topologies.
- Rust owns origin match, ticket parse, SHA-256, one-shot grant consume, subprotocol echo, the session expiry timer, close codes, and fan-out.
- Python runs once per connection (`open`), once per recheck interval, and once per inbound frame, through the reserved handler id `REALTIME_HANDLER_ID`.
- The ticket POST stays in Python and inserts the grant with `_vertebra.realtime_grant_put`. One ingress-owned store serves every worker.
- Room publications travel on private pub/sub topics that the public `/__vertebra/ws/` and `/__vertebra/sse/` endpoints cannot reach.
- Room identity is the room channel. A resolver that returns an equal room keeps the socket open.
- The ASGI path of `LiveStateTicketMount` stays for other ASGI hosts, with its four in-place costs removed.
- `Embedded` with more than one worker process refuses to start with authorized realtime mounts.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

`LiveStateTicketMount` needs an ASGI `websocket` scope, and the Vertebra ASGI runner has none. [^realtime-auth] The feature therefore runs only on a third-party ASGI server. [^research] Rust already has the handshake helpers, the connection driver, and the broker, with no authorization hook. [^ws-mount] [^ws-upgrade]

This chapter delivers root requirement R8 and the shared contract "Authorized WebSocket mount and ingress ticket store". [^root-spec]

### 1.2 Verified Code Facts

Each fact below was read in the code at `dd43135e`.

| Fact | Where | Consequence |
| --- | --- | --- |
| `ServerState::ws_mounts` has no caller outside tests | `server.rs`, `main.rs` | No Python-to-Rust WebSocket mount path exists; this chapter adds one |
| `MemoryRealtimeTicketStore` is per process | `realtime_auth.py` | A ticket minted on one worker fails on another |
| `validate_origin` ignores case and allows an empty list | `ws_mount.rs` | Not usable for exact match |
| `negotiate_subprotocol` picks in client order | `ws_mount.rs` | Not usable; the mount picks in server order |
| `payload_to_ws_outgoing` sends valid UTF-8 as text | `response.rs` | Small MessagePack frames would go out as text; rooms always send binary |
| `/__vertebra/ws/{topic}` and `/__vertebra/sse/{topic}` subscribe to any topic without authorization, and `*` patterns match every topic | `response.rs`, `pubsub.rs` | Room topics need a private namespace |
| `PubSubBroker::publish_internal` copies each payload into the SSE hub as lossy UTF-8 | `pubsub.rs` | Private topics skip the mirror |
| SHM worker `pubsub_publish` rejects frames above 256 bytes (`CHAN_MAX_PAYLOAD_BYTES`) | `vertebra-py/src/broker.rs`, `vertebra-core/src/bridge.rs` | LiveState frames need a larger carrier (t09) |
| `ShmCache::add` evicts a live entry when its 16-step probe window is full | `vertebra-core/src/broker.rs` | The grant table needs an insert that refuses instead |
| `ShmCache::delete` returns `true` to exactly one caller for a live key | `vertebra-core/src/broker.rs` | Gives a cross-process one-shot consume |
| z-pages reach Python through a reserved handler id and `dispatch_to_worker` | `response.rs`, `worker.py` | The same pattern carries realtime operations in both topologies |
| In `Embedded` with several worker processes each child owns its own `PubSubBroker` | `server.rs` | Sockets on one child never see publications from another |

### 1.3 Relevant OKF Knowledge Chapters & Skills

Read `knowledge/domains/framework/live-state.md`, `knowledge/architecture/runtime/topologies-and-embedding.md`, `knowledge/patterns/rust/ffi-and-gil-discipline.md`, and `knowledge/architecture/http/protocol-and-offload-modules.md`. [^live-state] [^topologies] Use the `http-ingress`, `pyo3-bridge`, `runtime-ipc`, and `python-framework` skills under `.agents/skills/`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R8.1 Authorized upgrade**: Rust validates and accepts or rejects the upgrade as section 2.4 states.
- **R8.2 Ingress grant store**: One store per ingress holds grants with expiry, a capacity bound, and one-shot consume (2.3).
- **R8.3 Grant insertion**: The ticket POST inserts through `_vertebra.realtime_grant_put` in every topology (2.5).
- **R8.4 Python operations**: `open`, `frame`, `recheck`, and `close` reach Python through `REALTIME_HANDLER_ID` (2.6).
- **R8.5 Room identity**: Recheck keeps the socket when the resolver returns a room with the same channel (2.7).
- **R8.6 Fan-out**: Publications go through private pub/sub topics and reach sockets without the GIL (2.8).
- **R8.7 SHM publication size**: `pubsub_publish` from an SHM worker carries payloads above one channel slot, in order (2.9).
- **R8.8 Registration**: `App.mount` plus the CLI offload plan configure the ingress with no extra user step (2.10).
- **R8.9 ASGI path in place**: Opcode byte check, expiry-ordered store, one header view, and channel identity (2.11).
- **R8.10 Evidence**: Rust tests, a real-server test in both topologies, stubs with stubtest, and a before/after fan-out measurement.
- **R8.11 Docs**: The primary example runs on the Vertebra ingress.

### 2.2 Mount Configuration

The offload JSON gains the key `realtime_mounts`, a list of this object. `OffloadPlanPayload` and `ServerConfig` gain `realtime_mounts: Vec<RealtimeMountConfig>` in `config.rs`.

```rust
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RealtimeMountConfig {
    pub path_prefix: String,
    pub audience: String,
    pub origins: Vec<String>,
    pub protocols: Vec<String>,
    pub socket_credentials: bool,
    pub cookie_credentials: bool,
    pub recheck_ms: u64,
    pub max_pending: u32,
    pub allow_insecure_loopback: bool,
}
```

| Field | Python source |
| --- | --- |
| `path_prefix` | Normalized mount prefix; equals the ASGI `root_path` and the grant `mount` |
| `audience` | `audience=` |
| `origins` | `WebViewOriginPolicy.origins` |
| `protocols` | `(*protocols, LIVE_STATE_PROTOCOL)`, in server preference order |
| `socket_credentials` | `socket_authenticate is not None` |
| `cookie_credentials` | `WebViewOriginPolicy.allow_credentials` |
| `recheck_ms` | `recheck_seconds * 1000`, rounded up |
| `max_pending` | New `max_pending=` argument, default 4096 |
| `allow_insecure_loopback` | `allow_insecure_loopback=` |

`ServerState` gains `realtime: Option<Arc<RealtimeIngress>>`. It is `None` when the list is empty, so a server without mounts pays nothing.

### 2.3 Grant Record and Stores

`vertebra-core/src/realtime.rs` owns the record, its codec, and the shared table. `vertebra-http/src/realtime.rs` owns `GrantStore`.

```rust
pub const GRANT_DIGEST_BYTES: usize = 32;
pub const GRANT_MAX_SESSION_BYTES: usize = 4096;
pub const GRANT_MAX_FIELD_BYTES: usize = 128;
pub const REALTIME_GRANTS_ENV: &str = "VERTEBRA_REALTIME_GRANTS";

pub struct GrantRecord {
    pub digest: [u8; 32],
    pub mount: String,
    pub audience: String,
    pub origin: String,
    pub topic: String,
    pub session: Vec<u8>,
    pub expires_at_ms: u64,
    pub session_expires_at_ms: u64,
}

pub enum GrantPut { Stored, Full, Duplicate }

pub struct SharedGrantTable { /* wraps ShmCache */ }
impl SharedGrantTable {
    pub fn create(name: &str, max_pending: u32) -> Result<Self, BrokerError>;
    pub fn env_value(&self) -> String;               // "{name}:{slots}"
    pub fn open(env_value: &str) -> Result<Self, BrokerError>;
    pub fn put(&self, record: &GrantRecord, now_ms: u64) -> GrantPut;
    pub fn take(&self, digest: &[u8; 32], now_ms: u64) -> Option<GrantRecord>;
    pub fn unlink(&self) -> bool;
}
```

```rust
pub enum GrantStore { Local(LocalGrantTable), Shared(SharedGrantTable) }
impl GrantStore {
    pub fn put(&self, record: GrantRecord, now_ms: u64) -> GrantPut;
    pub fn consume(&self, digest: &[u8; 32], mount: &str, audience: &str,
                   origin: &str, topic: &str, now_ms: u64) -> Option<GrantRecord>;
}
```

- `session` is the MessagePack encoding of `RealtimeSession`. Rust never decodes it.
- `mount`, `audience`, `origin`, and `topic` are each at most `GRANT_MAX_FIELD_BYTES`.
- `LocalGrantTable` is a `Mutex` over a `HashMap<[u8; 32], GrantRecord>` and a `BTreeSet<(u64, [u8; 32])>` ordered by expiry. `put` pops expired heads, then refuses at `max_pending`.
- `SharedGrantTable` stores the head entry under the digest and session overflow under `digest || index`. It writes continuations first and the head last with `ShmCache::add_no_evict`. `take` reads the head, then requires `ShmCache::delete(head)` to return `true`.
- `ShmCache::add_no_evict` is new. It behaves as `add` and returns `false` where `add` would select a clock victim.
- The shared region holds `next_power_of_two(max_pending * 8)` slots and is named `vertebra-rtg-{pid}`.
- `consume` removes the grant first, then compares the four bindings. A mismatch returns `None` and the ticket is spent. This is stricter than the Python store, which leaves a mismatched grant in place.
- Time is Unix milliseconds from `SystemTime`. An expired grant is never returned.

| Topology | Store | Created by |
| --- | --- | --- |
| `Embedded`, one process | `Local` | `main.rs`, capacity is the sum of `max_pending` |
| `Shm` on Unix | `Shared` | `main.rs` before workers spawn; workers receive `VERTEBRA_REALTIME_GRANTS` |
| `Shm` on non-Unix (bridge dispatcher) | `Local` | `main.rs` |
| `Embedded`, several worker processes | none | Startup fails with a message that names `--topology shm` and `--workers 1` |

### 2.4 Authorized Upgrade

`response.rs` checks `state.realtime` inside the existing `Upgrade` header branch, before `match_ws_mount`. A request matches when its path is `{path_prefix}/{topic}` and `topic` passes `valid_topic`.

```rust
pub fn valid_topic(topic: &str) -> bool;            // [A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}
pub fn origin_allowed(origins: &[String], origin: &str) -> bool;   // byte-exact
pub enum TicketOffer<'a> { None, One(&'a str), Invalid }
pub fn parse_offer<'a>(headers: &'a HeaderMap, protocols: &[String])
    -> (TicketOffer<'a>, Option<&'a str>);
pub fn ticket_digest(ticket: &str) -> [u8; 32];     // SHA-256 of the ASCII ticket
pub async fn handle_realtime_upgrade(parts: &http::request::Parts, on_upgrade: Option<OnUpgrade>,
    peer_ip: IpAddr, mount: &RealtimeMount, topic: &str, state: &Arc<ServerState>) -> HttpResponse;
```

`parse_offer` splits every `Sec-WebSocket-Protocol` value on commas. An item that starts with `vertebra.ticket.` is a ticket. Exactly one ticket of 43 characters from `[A-Za-z0-9_-]` gives `One`; anything else gives `Invalid`. The selected protocol is the first entry of `protocols`, in server order, that the client offered with an exact match.

Steps run in this order. Every rejection carries `cache-control: no-store` and an empty body.

| Step | Check | Failure |
| --- | --- | --- |
| 1 | Valid RFC 6455 upgrade (`is_websocket_upgrade_parts`) | 400 |
| 2 | Secure transport: TLS on the connection, or `allow_insecure_loopback` with a loopback bind address | 403 |
| 3 | One `Origin` header at most; when present it is in `origins` | 403 |
| 4 | Ticket offer is not `Invalid`; with a ticket, `Origin` and a selected protocol are both present | 403 |
| 5 | Ticket: `GrantStore::consume` with the mount prefix, audience, origin, and topic | 401 |
| 6 | No ticket: `socket_credentials` is set and the request has an `Origin` or a bearer `Authorization` | 401 |
| 7 | Backpressure permits, as `handle_ws_upgrade` acquires them | existing rejection |
| 8 | `open` operation returns 200 with one topic and one expiry record (2.6) | status from Python: 401, 403; malformed reply 502; timeout 504; no worker 503 |
| 9 | Session expiry from the `open` reply is in the future | 401 |

On success Rust answers 101 through `build_handshake_response` with the selected protocol and never echoes the ticket item. The connection then runs as section 2.6 states.

| Event | Close code |
| --- | --- |
| Session expiry timer fires | 1008 |
| Recheck denies, fails, or times out | 1008 |
| Text frame from the client | 1003 |
| Python rejects a frame as malformed (status 400) | 1007 |
| Python no longer knows the connection (status 410) | 1012 |
| Frame operation times out or the worker is unavailable | 1011 |
| The subscriber lags the broadcast channel | 1013 |
| Server shutdown | 1001, through `WsConnectionRegistry::close_all` |

A lagged socket closes so the client reconnects and sends `SYNC_REQUEST`. It never continues with missing frames.

### 2.5 Grant Insertion FFI

`vertebra-py/src/realtime.rs` adds one function. `_vertebra.pyi` gains the same signature and the name in `__all__`.

```python
def realtime_grant_put(
    digest: bytes,
    mount: str,
    audience: str,
    origin: str,
    topic: str,
    session: Buffer,
    expires_at_ms: int,
    session_expires_at_ms: int,
) -> bool: ...
```

- Returns `True` when stored and `False` when the store is full or the digest exists.
- Raises `ValueError` for a digest that is not 32 bytes, a field above its limit, or a session above `GRANT_MAX_SESSION_BYTES`.
- Raises `RuntimeError` when no ingress store is reachable.
- Resolution order: the `BatchBridge` grant sink when the transport is not SHM; then the region named by `VERTEBRA_REALTIME_GRANTS`, opened once and cached in a `OnceLock`.
- `vertebra-core/src/bridge.rs` gains `RealtimeGrantSink = Arc<dyn Fn(GrantRecord) -> GrantPut + Send + Sync>` with `set_realtime_grant_sink`, `clear_realtime_grant_sink`, and `put_realtime_grant(record) -> Result<GrantPut, Box<GrantRecord>>`, modeled on the pub/sub sink. Without a sink the record comes back so the caller writes it to the shared region without a copy.
- GIL: both paths are a short lock or a lock-free probe with one copy of at most 4.5 KB. The function does not call `py.detach`.

### 2.6 Python Operations

`routing.rs` adds `pub const REALTIME_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0002;`. `_dispatch.py` adds `_REALTIME_HANDLER_ID` with the same value. The ingress builds a `PendingRequest` with that handler id, the request path, compact headers, and a binary body. Integers are little-endian.

| Op | Body | Headers |
| --- | --- | --- |
| `open` (1) | `[1][conn_id u64][ip_len u8][client_ip][origin_len u16][origin][session_len u16][session]` | Request headers without `sec-websocket-protocol`; without `authorization` and `cookie` on the ticket path; without `cookie` unless `cookie_credentials` and an `Origin` are present |
| `frame` (2) | `[2][conn_id u64][payload]` | none |
| `recheck` (3) | `[3][conn_id u64]` | none |
| `close` (4) | `[4][conn_id u64][code u16]` | none |

`session_len` is zero on the socket-credential path. `origin_len` is zero when the header is absent.

Replies use the response status and a body of records `[kind u8][len u32][bytes]`.

| Kind | Meaning | Used by |
| --- | --- | --- |
| 1 | Send these bytes to this socket as one binary message | `open`, `frame` |
| 2 | Publish these bytes on the connection's room topic | `frame` |
| 3 | Room topic, UTF-8, starting with the private prefix | `open`, required once |
| 4 | Session expiry, Unix milliseconds as `u64` | `open`, required once |

| Op | Status |
| --- | --- |
| `open` | 200 accept; 401 no active session; 403 room denied |
| `frame` | 200 with records; 400 malformed frame; 410 unknown connection |
| `recheck` | 204 keep; 403 deny; 410 unknown connection |
| `close` | 204 always; Rust does not wait for it beyond one second |

Rules for the Rust connection task:

- One operation per connection is in flight at a time. The task awaits each reply before it sends the next operation, so frame order is preserved.
- Worker choice: `Bridge` uses `dispatch_single`; `Direct` uses `dispatch_requests`; `Shm` uses `dispatch_to_worker(home, ..)` with `home = stable_hash64("{path_prefix}/{topic}") % worker_count()`. Every socket of one topic reaches the same worker.
- Timeouts: `open` 10 s, `frame` 30 s, `recheck` 10 s. Each dispatch holds a `CorrelationCancelGuard`.
- The recheck timer ticks every `recheck_ms`. The expiry timer is one `sleep_until` at the kind-4 instant.
- The task subscribes with `PubSubBroker::subscribe_raw(room_topic)` before it sends 101, so no publication is missed after `open`.
- Outbound messages use the new `WsOutgoing::BinaryShared(Bytes)` variant, which `run_ws_connection` sends without a copy.
- On any exit the task sends `close` to Python and drops its subscription.

Python side, in the new module `vertebra/server/_realtime.py`:

```python
class RealtimeRequest(msgspec.Struct, frozen=True, gc=False):
    path: str
    body: bytes
    headers: Any

class RealtimeConnections:
    def __init__(self, mounts: Sequence[tuple[str, LiveStateTicketMount]]) -> None: ...
    async def handle(self, request: RealtimeRequest) -> tuple[int, bytes]: ...

def shared_connections(mounts: Sequence[tuple[str, LiveStateTicketMount]]) -> RealtimeConnections: ...
```

`Worker` collects the `LiveStateTicketMount` instances in its mounts whose prefixes appear in the `realtime_mounts` of `VERTEBRA_OFFLOAD_CONFIG`, and takes the process-wide registry from `shared_connections`, because embedded worker threads share mount objects and the ingress may send a connection's operations to any of them. It answers `_REALTIME_HANDLER_ID` requests the way it answers z-page requests: copy the request into a `RealtimeRequest`, schedule `handle` on the loop, and reply with `submit_response_raw`. The registry maps `conn_id` to the mount, room socket, and the event loop that opened it under a `threading.Lock`.

`LiveStateTicketMount` gains the methods the registry calls:

```python
def ingress_config(self, prefix: str) -> dict[str, Any]: ...
def attach_ingress(self, prefix: str) -> None: ...
async def open_socket(self, *, topic: str, origin: str | None, client_ip: str,
                      headers: Mapping[str, str], session: bytes | None) -> RoomSocket | int: ...
async def socket_frame(self, socket: RoomSocket, payload: bytes) -> tuple[list[bytes], list[bytes]]: ...
async def recheck_socket(self, socket: RoomSocket) -> bool: ...
def room_topic(self, socket: RoomSocket) -> str: ...
async def publish(self, channel: str, payload: bytes) -> None: ...
```

`RoomSocket` is a `msgspec.Struct(frozen=True, gc=False)` with `room`, `context`, `session`, and `topic`. `open_socket` returns an HTTP status on denial. `socket_frame` returns `(direct, publications)` and raises `ValueError` for a malformed frame.

### 2.7 Room Identity

Room identity is `LiveStateRoom.channel`. `open` keeps the room object the resolver returned. A recheck passes when the resolver returns a room whose `channel` equals the connected room's channel. `None`, `PermissionDeniedError`, or a different channel denies. Frames keep going to the room object from `open`. The ASGI path and the ingress path share one helper, `_same_room`.

### 2.8 Private Topics and Fan-out

`pubsub.rs` adds `pub const PRIVATE_TOPIC_PREFIX: &str = "\u{0}rt:";` and `pub fn is_private_topic(topic: &str) -> bool`. The room topic is `"\u{0}rt:{path_prefix}:{channel}"`, built in Python by `LiveStateTicketMount._room_topic` and returned in the kind-3 record. [^pubsub] Rust rejects an `open` reply whose topic lacks the prefix.

- `publish_internal` skips pattern channels and the SSE mirror for a private topic.
- `match_ws_mount` and the `/__vertebra/sse/` fast path answer 404 for a topic that starts with the prefix.
- `LiveStateTicketMount.publish(channel, payload)` calls `pubsub_publish(self._room_topic(channel), payload)`. It is the `publish_fn` for rooms on the ingress. It raises `RuntimeError` when the mount is not attached to an ingress.
- `socket_frame` classifies each frame from `room.handle_client_frame` by its opcode byte. `SYNC_RESPONSE` and `ACTION_RESULT` are direct (kind 1). Other frames are publications (kind 2) only when the room has no publisher, because a room with a publisher has already published them.
- `LiveStateRoom` gains the read-only property `has_publisher`.
- A publication costs Python one call. Each socket write runs on a Tokio task with the GIL released.

### 2.9 SHM Publications Above One Slot

In SHM mode with an initialized ring transport, `pubsub_publish_bytes` sends ordered stream frames on the reserved request id `PUBSUB_STREAM_ID` (`vertebra-core/src/ipc.rs`, `u64::MAX - 1`). The message body is `[topic_len u16][key_len u16][topic][key][payload]`. The last chunk carries `FLAG_FINAL`. The sender holds the SHM response lock for the whole message. `shm_reader.rs::drain_worker` intercepts that id before the stream pump table, reassembles per worker, and calls the dispatcher's pub/sub sink. A process with only `VERTEBRA_BROKER_SHM_FD` keeps the lease-table channel and its 256-byte limit.

### 2.10 Registration

- `LiveStateTicketMount(store=...)` becomes optional. The Python store serves the ASGI path only.
- `cli/plugin_registry.py` adds `_attach_realtime_mounts(app, raw)`, called next to `_attach_frontend_policy`. It writes `realtime_mounts` from `mount.ingress_config(prefix)` for each `LiveStateTicketMount` in `app.mounts`.
- `RealtimeConnections` calls `mount.attach_ingress(prefix)` for each mount the ingress serves, as listed in `VERTEBRA_OFFLOAD_CONFIG`. After that the ticket POST calls `realtime_grant_put` and never touches `store`.
- The ticket POST and preflight keep their current ASGI `http` code path through the Vertebra mount runner.

### 2.11 ASGI Path In Place

| Item | Fix |
| --- | --- |
| Opcode decode per outbound frame | `_DIRECT_OPCODE_BYTES = frozenset({0x05, 0x07})` at module level; test `frame[1]` after checking `len(frame) >= 2` and a fixarray header `0x92..0x9F` |
| Store rebuild at capacity | `MemoryRealtimeTicketStore` stores tickets in `framework/_expiry.py::ExpiringStore`: a dict plus an expiry heap; `put` pops expired heads, so the cost is amortized O(log n) |
| Three header dicts per upgrade | One pass builds `_UpgradeHeaders` with `origin`, `authorization`, `cookie`, and `fields` (non-credential headers). `fields` feeds `SecurityContext`. A `Mapping` view adds the allowed credentials for the authenticate callback without a copy |
| Recheck closes on a new room object | `_same_room` from 2.7 |

`ExpiringStore` is the helper the passkey challenge store also uses; `_expiry.py` and `framework/auth/passkeys.py` belong to ch09.

### 2.12 Edge-Case & Failure-Mode Matrix

| Case | Required behavior |
| --- | --- |
| Ticket redeemed twice | Second upgrade gets 401 |
| Ticket minted on worker A, upgrade served for worker B (`Shm`) | Accepted once |
| Ticket for another topic, origin, or mount | 401 and the ticket is spent |
| Grant store full | Ticket POST answers 503 |
| Two `Origin` headers | 403 |
| Session expires between consume and `open` reply | 401, no upgrade |
| Home worker unhealthy at `open` | 503 |
| Worker restarts with open sockets | Next operation gets 410 and the socket closes with 1012 |
| Resolver returns a fresh room with the same channel on recheck | Socket stays open |
| `GET /__vertebra/ws/%00rt:...` or pattern `*` | No room frames delivered |
| Free-threaded build, several Python threads | Registry lock guards the map; one operation per connection in flight |
| No realtime mount configured | `state.realtime` is `None`; no added request-path work |
| Non-Vertebra ASGI host | ASGI path works with the Python store |

### 2.13 Alternatives Considered

- A WebSocket scope in the Vertebra ASGI runner keeps every frame and every fan-out write in Python. The research brief rejects it.
- An embedded-only sink that hands Python a socket object, as WebTransport does, has no SHM form.
- Carrying the grant on the lease-table channel fails: slots hold 256 bytes and drains are asynchronous, so an upgrade can race the grant.
- Carrying the grant in the ticket POST response header would add a check to every response.

## 3. Documentation & OKF Knowledge Plan

[5/5 files documented]

- `docs/usage/queues-and-realtime.md` — the authenticated LiveState section uses `App.mount` on the Vertebra ingress as the primary example; the third-party ASGI host becomes a short secondary note.
- `docs/usage/native-webview.md` and `docs/usage/native-webview-identity.md` — links and wording match the new primary path.
- `.agents/bundles/knowledge/domains/framework/live-state.md` — "Authenticated room sockets" describes the ingress path, the grant store, room identity, and private topics.
- `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md` — adds `realtime.rs`, `realtime_mounts`, and `REALTIME_HANDLER_ID`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Research item | Tasks |
| --- | --- | --- |
| R8.1 | Boundary: origin, ticket parse, SHA-256, subprotocol, expiry timer, close 1008 | t03, t06 |
| R8.2 | Boundary: ingress-owned store with expiry | t02, t03 |
| R8.3 | Boundary: ticket POST inserts through `_vertebra`; worker-local store | t04, t05, t07 |
| R8.4 | Boundary: Python once per connection, per recheck, per inbound frame | t06, t07 |
| R8.5 | In-place: `:354` room object identity | t01, t07 |
| R8.6 | Boundary: publications use `pubsub_publish` | t03, t06, t07 |
| R8.7 | Boundary: publications use `pubsub_publish` (SHM size limit found in code) | t09 |
| R8.8 | Registration from `App` and the offload plan | t05, t08 |
| R8.9 | In-place: `:383-388`, `:147-155`, `:425-460`, `:354` | t01 |
| R8.10 | R13 evidence | t02..t07, t09, t10 |
| R8.11 | Docs | t11 |

## 5. Implementation Plan

- [x] [3dac329b] t01 — Fix the ASGI mount in place (tasks/t01-asgi-mount-in-place.md)
- [x] [843fb8ec] t02 — Grant record and shared grant table (tasks/t02-grant-record-and-shared-table.md)
- [x] [3dac329b] t03 — Ingress grant store, handshake checks, private topics (tasks/t03-ingress-grant-store-and-handshake.md)
- [x] [3dac329b] t04 — `realtime_grant_put` FFI and stubs (tasks/t04-grant-put-ffi.md)
- [x] [3dac329b] t05 — Mount configuration, server state, and startup wiring (tasks/t05-mount-config-and-startup.md)
- [x] [4341f381] t06 — Authorized upgrade and connection task (tasks/t06-upgrade-and-connection-task.md)
- [x] [3dac329b] t07 — Worker realtime operations and mount ingress methods (tasks/t07-worker-realtime-operations.md)
- [x] [3dac329b] t08 — Offload plan registration (tasks/t08-offload-registration.md)
- [x] [3dac329b] t09 — SHM publications above one slot (tasks/t09-shm-publication-stream.md)
- [x] [3dac329b] t10 — Real-server test and fan-out measurement (tasks/t10-real-server-test-and-measurement.md)
- [x] [3dac329b] t11 — Docs and knowledge (tasks/t11-docs-and-knowledge.md)

Order: t01, t02, and t09 start together. t03 and t04 follow t02 and run together. t05 follows t03, t04, and t09, because t09 and t05 both edit `main.rs`. t06 follows t05. t07 follows t01 and t04. t08 follows t07. t10 follows t06, t08, and t09. t11 follows t10.

### Chapter Recovery Checkpoint

Run after `make dev`. Each command finishes in under 60 seconds.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core realtime
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http realtime
uv run --no-sync pytest src/py/tests/unit/framework/test_realtime_auth.py src/py/tests/unit/framework/test_expiry_store.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/server/test_realtime_grants.py src/py/tests/unit/cli/test_realtime_offload.py -q
make lint-all
```

## 6. Current State & Remaining Plan Snapshot

All eleven tasks are completed. The grant table and ingress grant store are in `843fb8ec`, the authorized upgrade, worker operations, and real-server test in `3dac329b`, the per-request TLS marker in `4341f381`, and the macOS cross-process wait fix in `ba0cc261`. The embedded multi-process refusal and the stricter consume rule stay recorded as open questions in `planner-notes.md`.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 9.
[^root-spec]: [Root spec](../../spec.md), requirement R8 and section 2.2.
[^realtime-auth]: `src/py/vertebra/framework/realtime_auth.py`, class `LiveStateTicketMount`.
[^ws-mount]: `src/rs/vertebra-http/src/ws_mount.rs`, `run_ws_connection`, `validate_origin`, `negotiate_subprotocol`.
[^ws-upgrade]: `src/rs/vertebra-http/src/response.rs`, `handle_ws_upgrade` and `handle_zpages_request_with_timeout`.
[^pubsub]: `src/rs/vertebra-http/src/pubsub.rs`, `PubSubBroker::publish_internal`.
[^topologies]: [Runtime topologies and Python embedding](../../../../knowledge/architecture/runtime/topologies-and-embedding.md).
[^live-state]: [Live state synchronization](../../../../knowledge/domains/framework/live-state.md).
