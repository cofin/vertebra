---
type: Spec
flow_id: native-hot-paths
title: Native SSE hub for agent streams
description: Bind the Rust SSE hub to Python so MCP, A2A, and chat-controller streams publish once and fan out, replay, and close in the ingress in both runtime topologies.
status: draft
state: active
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
parent_flow: native-hot-paths
chapter_id: ch06-native-sse-hub
planning_status: complete
depends_on_chapters: [ch02-sse-framing-and-broker, ch03-mcp-request-path, ch04-a2a-request-path]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: "native-hot-paths:ch06:t09"
last_verified_checkpoint: null
last_reviewed_commit: null
generated: {by: flow/0.35.0, at: "2026-11-29T04:10:00Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 7
  - id: root
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirement R6 and shared contracts
  - id: rust-sse
    resource: src/rs/vertebra-http/src/sse.rs::SseHub
    title: Rust SSE hub, topic buffer, and event encoder
  - id: stream-registry
    resource: src/rs/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry
    title: Ordered stream frame delivery shared by embedded and SHM dispatchers
  - id: topologies
    resource: .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
    title: Runtime topologies and Python embedding
  - id: ffi
    resource: .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
    title: FFI and GIL discipline
tags: [sse, rust-boundary, agent, mcp, a2a, ipc]
---
# Native SSE hub for agent streams

<!-- truth: start -->
Python publishes each stream event once with `_vertebra.sse_publish`. A handler authorizes, then returns a `TopicSubscription`; the ingress attaches the connection to the hub topic. `SseHub` owns framing, fan-out, replay, heartbeats, lag handling, terminal close, owner limits, and eviction. Publishes and attach requests travel as `VRSF` stream frames with two new flags, so one ordered path serves embedded and shared-memory topologies. Agent topics live in a scoped map that `/__vertebra/sse/{topic}` cannot reach. Cache stores gain an atomic capped append that replaces the replay list rewrite. MCP, A2A, and chat-controller turn streams select the hub through `SseStreamBroker.attach`; ASGI and WSGI extension mounts keep the Python broker.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Agent streams build, copy, and fan out every frame in Python, one pump per subscriber. [^research] The Rust hub already frames, replays, and heartbeats, but only for the public route `/__vertebra/sse/{topic}`. [^rust-sse] This chapter delivers root requirement R6. [^root]

### 1.2 Upstream Execution Baseline

Work starts after ch02, ch03, and ch04 complete. Symbol names follow the ch01 renames. Commits stay local, signed, and conventional.

### 1.3 Code Analysis & Interface Summary

| Fact verified at `dd43135e` | Consequence |
| --- | --- |
| `SseHub` is held as `ServerState.sse_hub` and served only by the public fast path in `response.rs` | Agent topics need a separate scoped map |
| `SseHub.topics` never shrinks and the public route creates a topic per GET | Idle eviction also covers public topics |
| A lagged subscriber receives `: lagged N` and loses frames | Lag recovers from the ring or ends with a signal |
| `SseEvent.data` is a `String` and lines end with CRLF | A byte encoder matches ch02 `SseFrame.encode()` output |
| Streaming responses reach the wire as `VRSF` frames through `ResponseStreamRegistry` in both topologies [^stream-registry] | Control frames reuse this path |
| All `VRSF` frames use the xlarge response tier | One publish must fit one slot |
| `pubsub_publish` crosses SHM on a lease-table channel capped at 256 bytes | That channel carries detach notices only |
| No ingress-to-worker disconnect signal exists | The hub reports detaches for the registration map |
| `_stream_async_iterable` submits one frame per yielded chunk | Hub streams skip it entirely |
| `CacheSseStreamBroker.publish` rewrites the replay list and a session index per frame | Capped append replaces both |
| Redis and Valkey drivers expose `eval_script`, `publish`, and listeners | One Lua call appends, trims, expires, and relays |
| `shm://` values cap at 856 bytes; object stores have no atomic append | Capped append rejects those schemes |

### 1.4 Relevant OKF Knowledge Chapters & Skills

Read the topologies chapter [^topologies] and the FFI chapter [^ffi] before any Rust task. Use `.agents/skills/pyo3-bridge`, `http-ingress`, `runtime-ipc`, and `python-framework`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R6.1 Wire**: Publish and attach cross embedded and SHM transports as flagged `VRSF` frames.
- **R6.2 Hub**: `SseHub` adds scoped topics, byte framing, replay modes, a replay-window signal, bounded lag, terminal close, owner limits, eviction, and detach notices.
- **R6.3 Binding**: `_vertebra` exposes publish, topic control, `TopicSubscription`, and the dispatcher recognizes the marker.
- **R6.4 Shared replay**: Cache stores expose atomic capped append and read; `CacheSseStreamBroker` uses them.
- **R6.5 Transport selection**: `SseStreamBroker.attach` returns a marker on the hub transport and a byte iterator on the Python transport.
- **R6.6 Consumers**: MCP session, listen, progress, and task-status streams, A2A task streams, and controller turn streams run on the hub under native mounts.
- **R6.7 Evidence**: Rust unit tests, a real-server test in both topologies, stubtest, and per-event measurements.

### 2.2 Wire Contract (`vertebra-core`: `ipc.rs`, `sse_control.rs`)

| Symbol | Value | Meaning |
| --- | --- | --- |
| `FLAG_SSE_PUBLISH` | `1 << 6` | Frame is a hub control op; `request_id` and `status` are zero |
| `FLAG_SSE_ATTACH` | `1 << 7` | Frame completes `request_id` with a hub subscription |

A publish frame has flags `FLAG_STREAMING | FLAG_SSE_PUBLISH`. Its `headers_raw` holds the `TopicOp` block and its `body` holds the event data. An attach frame has flags `FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL | FLAG_SSE_ATTACH`. Its `headers_raw` holds compact response headers and its `body` holds the `AttachRequest` block.

```rust
pub enum TopicOpKind { Event = 0, Terminal = 1, End = 2, Close = 3, Configure = 4 }

pub struct TopicOp<'a> {
    pub kind: TopicOpKind,
    pub topic: &'a str,
    pub id: &'a str,
    pub event: &'a str,
    pub seq: u64,
    pub pause: bool,
    pub replay_capacity: u32,
    pub idle_ttl_ms: u32,
    pub owner: &'a str,
}

pub enum ReplayMode { Live = 0, Cursor = 1, Retained = 2 }

pub struct AttachRequest<'a> {
    pub topic: &'a str,
    pub replay: ReplayMode,
    pub cursor: &'a str,
    pub resume_seq: u64,
    pub owner: &'a str,
    pub max_owner_streams: u16,
    pub reject_status: u16,
    pub reject_body: &'a [u8],
    pub exceeded_frame: &'a [u8],
    pub prelude: &'a [u8],
    pub data_prefix: &'a [u8],
    pub data_suffix: &'a [u8],
    pub detach_channel: &'a str,
    pub evict_on_detach: bool,
    pub end_on_pause: bool,
}

pub const SSE_TOPIC_MAX_BYTES: usize = 200;
pub fn encode_topic_op(op: &TopicOp<'_>, dst: &mut Vec<u8>) -> Result<(), SseControlError>;
pub fn decode_topic_op(raw: &[u8]) -> Option<TopicOp<'_>>;
pub fn encode_attach_request(req: &AttachRequest<'_>, dst: &mut Vec<u8>) -> Result<(), SseControlError>;
pub fn decode_attach_request(raw: &[u8]) -> Option<AttachRequest<'_>>;
```

Both blocks start with a version byte of `1` and use little-endian length prefixes. Decoders return `None` for a bad version, a short buffer, or invalid UTF-8.

`TopicOpKind` semantics: `Event` appends and broadcasts. `Terminal` appends, broadcasts, then ends every subscriber and keeps the ring. `End` ends subscribers and keeps the ring. `Close` ends subscribers and drops the topic. `Configure` creates the topic with its owner, capacity, and idle TTL. An `Event` with `pause` set ends only subscribers that attached with `end_on_pause`; A2A uses it for interrupted task states.

### 2.3 Transport Path Per Topology

| Step | Embedded | Shared memory |
| --- | --- | --- |
| Python call | `sse_publish` or `submit_topic_subscription` | same |
| Submit | `ResponseSubmitter.submit_stream_frame_inner` → `BatchBridge.submit_stream_frame` | same function → `submit_shm_stream_frames` → xlarge response ring |
| Ingress entry | stream sink → `ResponseStreamRegistry.deliver_blocking` | `drain_worker` → `StreamPumpTable.dispatch` → `ResponseStreamRegistry.deliver` |
| Hub call | `route_hub` on the Python thread | `route_hub` on the reader task |
| Detach notice | `BatchBridge.push_sse_detached` | lease-table channel named by the worker |

A worker's frames stay ordered because each worker has one stream sink or one response ring. A prelude, an attach, and later publishes from one worker therefore arrive in order. `SseHub` stores a Tokio runtime handle because embedded attaches arrive on a Python thread.

In SHM, `StreamPumpTable.dispatch` forwards publish frames before its first-frame check, since they carry no `FLAG_HEADERS_SENT`. Attach frames are first and terminal, so the existing branch delivers them without a pump.

A publish or attach larger than `max_stream_frame_payload()` raises `ValueError`. Control frames are never chunked.

### 2.4 Hub Contract (`vertebra-http`: `sse.rs`)

```rust
pub struct SseHubConfig {
    pub replay_capacity: usize,        // 256
    pub heartbeat_interval: Duration,  // 15 s
    pub subscriber_queue: usize,       // 64
    pub idle_ttl: Duration,            // 3600 s
    pub max_scoped_topics: usize,      // 100_000
    pub sweep_interval: Duration,      // 30 s
}

pub enum AttachOutcome {
    Stream(mpsc::Receiver<Result<Frame<Bytes>, Infallible>>),
    Rejected { status: u16, body: Bytes },
    NotFound,
}

pub type DetachSink = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;

impl SseHub {
    pub fn with_config(config: SseHubConfig) -> Self;
    pub fn apply(&self, op: TopicOp<'_>, data: Bytes);
    pub fn attach(&self, request: AttachRequest<'_>) -> AttachOutcome;
    pub fn set_detach_sink(&self, sink: DetachSink);
    pub fn scoped_topic_count(&self) -> usize;
    pub fn owner_stream_count(&self, owner: &str) -> usize;
    pub fn sweep(&self, now: Instant) -> usize;
}

pub fn encode_frame(id: &str, event: &str, data: &[&[u8]], dst: &mut BytesMut);
```

- **Scoped topics**: `apply` and `attach` use a second map. `publish`, `publish_raw`, and `subscribe_response` keep the public map. A scoped topic records its owner at creation; an attach with a different owner returns `NotFound`.
- **Framing**: `encode_frame` output equals ch02 `SseFrame.encode()` for the same id, event, and data. It splits only on LF, CR, and CRLF.
- **Ring**: Each entry holds `seq`, `id`, `event`, `data`, and the encoded frame. `seq` is the caller's when non-zero, otherwise the topic counter. The ring keeps entries in `seq` order and records applied sequences in a 64-wide window: a frame whose `seq` is already applied, or more than 64 below the newest, is dropped; a lower unseen `seq` is inserted in order and delivered once to live subscribers.
- **Replay**: `Live` sends nothing. `Cursor` sends entries after the cursor id. `Retained` sends every entry. A non-zero `resume_seq` sends entries above it instead.
- **Replay window exceeded**: A missing cursor, an evicted start, or a sequence gap sends `exceeded_frame` and ends the stream. An empty `exceeded_frame` becomes `event: resync` with empty data.
- **Bounded lag**: The per-subscriber queue holds `subscriber_queue` frames. On broadcast lag the task re-reads the ring above its last sequence. A gap ends the stream with the exceeded signal.
- **Envelope**: Non-empty `data_prefix` or `data_suffix` makes the hub frame `prefix + data + suffix` per subscriber. Otherwise subscribers share the stored frame bytes.
- **Owner limit**: `max_owner_streams > 0` and a full owner returns `Rejected` with the caller's status and body.
- **Eviction**: The sweeper drops topics with no subscribers after `idle_ttl`. It also drops idle public topics. At `max_scoped_topics`, a new topic evicts the longest-idle topic without subscribers, or the op is dropped and counted.
- **Detach notices**: When a subscription with a `detach_channel` ends, the hub calls the sink with the channel and topic. Failed SHM notices retry on each sweep.

### 2.5 Python Binding (`vertebra._vertebra`, module `vertebra-py/src/sse.rs`)

```python
def sse_publish(
    topic: str, id: str, event: str, data: Buffer | str, *, terminal: bool = False, pause: bool = False, seq: int = 0
) -> None: ...
def sse_open_topic(topic: str, *, owner: str = "", replay_capacity: int = 0, idle_ttl_ms: int = 0) -> None: ...
def sse_end_topic(topic: str) -> None: ...
def sse_close_topic(topic: str) -> None: ...
def sse_hub_ready() -> bool: ...
def sse_drain_detached() -> list[str]: ...
def submit_topic_subscription(
    request_id: int,
    subscription: TopicSubscription,
    status: int = 200,
    headers: Sequence[tuple[bytes, bytes]] | None = None,
) -> None: ...

@final
class TopicSubscription:
    def __new__(
        cls,
        topic: str,
        *,
        replay: Literal["live", "cursor", "retained"] = "live",
        cursor: str = "",
        resume_seq: int = 0,
        owner: str = "",
        max_owner_streams: int = 0,
        rejection: tuple[int, bytes] | None = None,
        exceeded_frame: Buffer = b"",
        prelude: Buffer = b"",
        data_prefix: Buffer = b"",
        data_suffix: Buffer = b"",
        headers: Sequence[tuple[str, str]] | None = None,
        notify_detach: bool = False,
        evict_on_detach: bool = False,
        end_on_pause: bool = False,
    ) -> Self: ...
    @property
    def topic(self) -> str: ...
    @property
    def replay(self) -> str: ...
    @property
    def cursor(self) -> str: ...
```

- `data` is the event payload encoded once by the caller. `str` uses its UTF-8 view; buffers use `with_buffer_slice`.
- Every function builds its control block with the GIL held, then submits through `submit_stream_frame_inner`, which already wraps the send in `py.detach`.
- `TopicSubscription` is a frozen, non-GC pyclass that copies its buffers at construction. It uses `immutable_type` and the gated `freelist` attribute. [^ffi]
- `notify_detach=True` fills `detach_channel` with `__vtb_sse_detach__<pid>` in SHM and a fixed marker in embedded mode.
- `sse_drain_detached` reads `BatchBridge.drain_sse_detached` when embedded and `ShmLeaseTable.drain_channel` in SHM, through the cached table in `broker.rs`.
- `sse_hub_ready` is true when a stream path exists: an SHM transport, or a bridge with a stream sink.
- The hub adds `content-type: text/event-stream`, `cache-control: no-cache, no-transform`, and `x-accel-buffering: no` when the response headers omit them.

### 2.6 Dispatcher Recognition (`server/_dispatch.py`)

`_dispatch_special_return` checks `type(raw) is TopicSubscription` and the `(status, headers, TopicSubscription)` tuple before `_extract_streaming_response`. It calls `submit_topic_subscription` and returns `True`. The check sits on the special-return path, so unary fast paths pay nothing. A marker that reaches an ASGI or WSGI adapter raises `TypeError` naming the native mount requirement.

### 2.7 Shared-Backend Replay Primitive (`vertebra.cache`)

```python
class SyncCacheStore:
    def append_capped(
        self, key: str, value: bytes, *, maxlen: int, ttl: float | None = None, channel: str | None = None
    ) -> int: ...
    def read_capped(self, key: str) -> tuple[int, list[bytes]]: ...
    def delete_capped(self, key: str) -> bool: ...
```

`AsyncCacheStore` has the same three coroutines.

- `append_capped` returns the 1-based sequence of the new entry. `read_capped` returns the last sequence and the retained entries, oldest first.
- Redis and Valkey run one Lua script through `eval_script`: `INCR`, `RPUSH`, `LTRIM`, `PEXPIRE`, and `PUBLISH` when `channel` is set. The relay payload is the decimal sequence, LF, then the value. Keys share one hash tag.
- `memory://` keeps a capped deque and counter per key under the `_MemoryState` lock.
- `shm://` and object-store schemes raise `ValueError`. Capped calls bypass the L1 tier.

### 2.8 Broker Surface and Transport Selection (`agent/core/sse.py`, `agent/core/sse_hub.py`)

```python
class SseStreamBroker:
    def attach(
        self,
        stream_id: str,
        *,
        owner_id: str | None = None,
        replay: Literal["live", "cursor", "retained"] = "live",
        cursor: str = "",
        prelude: Sequence[SseFrame] = (),
        max_streams_per_owner: int = 0,
        rejection: tuple[int, bytes] | None = None,
        exceeded_frame: SseFrame | None = None,
        envelope: tuple[bytes, bytes] | None = None,
        heartbeat_seconds: float = 15.0,
        on_detach: Callable[[str], None] | None = None,
        evict_on_detach: bool = False,
        end_on_pause: bool = False,
    ) -> StreamBody: ...

type StreamBody = AsyncIterator[bytes] | TopicSubscription

def scoped_topic(namespace: str, owner_id: str | None, stream_id: str) -> str: ...
def resolve_stream_broker(
    configured: SseStreamBroker | None,
    *,
    namespace: str,
    native_mount: bool,
    cache_store: SyncCacheStore | None = None,
    replay_capacity: int = 1024,
    ttl_seconds: float | None = 3600.0,
) -> SseStreamBroker: ...

class HubStreamBroker(SseStreamBroker): ...
```

- `SseStreamBroker.attach` and `CacheSseStreamBroker.attach` return a byte iterator with the same prelude, replay, exceeded, envelope, and terminal behavior as the hub.
- A full owner raises `StreamLimitExceededError` on the Python transport. On the hub transport the ingress answers with `rejection`. Call sites keep one `except` branch.
- `publish(stream_id, frame, *, terminal: bool = False, pause: bool = False) -> bool` ends the stream's subscribers after a terminal frame on every transport. A pause frame ends only `end_on_pause` subscribers.
- Consumers await `attach_async`, which has the same arguments. Only the shared-mode hub broker does I/O there.
- `open_topic(stream_id, *, owner_id=None) -> str` registers a stream before its first attach. The hub transport drops a publish to a stream that was never opened.
- `HubStreamBroker.attach` returns a `TopicSubscription`. Its `publish`, `disconnect`, and `close_session` call `sse_publish`, `sse_end_topic`, and `sse_close_topic`.
- `HubStreamBroker` keeps the registration map: stream id, topic, owner, and attach count. `reap()` drains detach notices, updates counts, and runs `on_detach` callbacks. `active_stream_ids()` reads this map.
- `scoped_topic` returns `<namespace>:<blake2b-16 hex of owner>:<stream_id>` and rejects results over `SSE_TOPIC_MAX_BYTES`.
- `resolve_stream_broker` returns the configured broker when one is given. Otherwise it returns `HubStreamBroker` when `native_mount` is true and the hub is ready, `CacheSseStreamBroker` when a cache store is given, and `SseStreamBroker` otherwise.
- Resolution runs on first broker use inside a worker, because the transport does not exist at import time.
- Native mounts (`MCPHttpHandler.mount`, the A2A native mount, the controller native mount) mark their service `native_mount`. `AsgiMCPApp`, `WsgiMCPApp`, the Litestar, Starlette, FastAPI, Flask, and Django mounts, the stdio transport, gRPC, and the A2A SDK mark it `python_streams`, which wins.

### 2.9 Multi-Ingress Deployments

One ingress owns one hub. Embedded with one process and SHM with any worker count need no shared store.

Embedded with `workers > 1` runs one hub per `SO_REUSEPORT` child, and several nodes run one hub each. There `HubStreamBroker` takes a Redis or Valkey cache store and runs in shared mode:

- A per-broker writer task batches `append_capped` calls with `channel` set, then calls `sse_publish` with the returned `seq`.
- One listener per process subscribes to the relay channel pattern and calls `sse_publish` with the relayed `seq`. The hub drops the origin's echo by sequence.
- `attach` reads `read_capped`, resolves the cursor, passes the missed frames as `prelude`, and sets `resume_seq`. A cursor outside the window returns the exceeded response without attaching.

Without a shared store, multi-ingress streams are process-local. A reconnect on another process receives not-found or the exceeded signal.

### 2.10 Consumer Migration

| Consumer | Python keeps | Hub does |
| --- | --- | --- |
| MCP session GET stream | Session lookup, owner check, version headers | Cursor replay, owner limit, heartbeats |
| MCP `subscriptions/listen` | Authorization, acknowledged frame as prelude, `_listen_registrations` | Fan-out, detach notice that removes the registration |
| MCP POST progress stream | Dispatch task, progress and final publish | Per-request topic, terminal close, eviction on detach |
| MCP task-status notifications | Publish to the session stream | Fan-out |
| A2A message stream, subscribe, resubscribe | Authorization, task snapshot as prelude, per-task topic set | Per-binding topic, JSON-RPC envelope per subscriber, terminal close |
| Controller `turns/{id}/stream` | Owner check, `_queued_turns` | Cursor replay, terminal close, TTL eviction |

- A2A publishes one encoding per open binding topic: v1.0 and v0.3 differ. JSON-RPC subscribers pass their request id as `data_prefix` and `data_suffix`.
- A2A typed-event generators stay for gRPC, the SDK, and extension hosts. The service publishes to the Python broker only when a `python_streams` consumer is registered.
- `HubStreamBroker.publish` returns whether the stream is registered, not whether a client received the frame. MCP delivery counts use that meaning on the hub.
- `AgentChatController.chat` stays a per-request Python stream; ch05 owns its per-token cost.

### 2.11 Edge-Case & Failure-Mode Matrix

| Case | Required behavior |
| --- | --- |
| Publish before the transport is initialized | `RuntimeError`; `resolve_stream_broker` never selects the hub there |
| Hub not bound to the dispatcher | Publish frames are dropped; attach completes with 503 |
| Attach to an unknown topic with `Live` | Topic is created and owned by the attach owner |
| Attach to a closed topic | Replay, then end without heartbeats |
| Cursor equals the terminal frame id | Empty 200 stream that ends |
| Client disconnects | Subscriber task ends, owner count drops, detach notice is queued |
| Worker dies in SHM | Topics stay until idle TTL; `close_worker` is unaffected |
| Server shutdown | `close_all` ends scoped and public subscribers |
| Payload contains U+2028 or U+0085 | One `data:` line |
| Free-threaded build | Hub state is `DashMap` and atomics; `HubStreamBroker` guards its map with a lock |
| Lease-table channel full | Notice retries on the next sweep |
| Marker returned under ASGI or WSGI | `TypeError` at the adapter |

### 2.12 Alternatives Considered

A dedicated bridge sink for publishes would need a second SHM path, and the 256-byte lease channel cannot carry frames. Redis Streams fit capped append but the Python drivers differ in pipeline shape, while `eval_script` is uniform. Selecting the transport per request with a context variable would add cost to every request.

## 3. Documentation & OKF Knowledge Plan

[5/5 files documented]

- `docs/usage/agent-protocols.md` — hub transport, native mount requirement, shared mode
- `docs/usage/queues-and-realtime.md` — scoped topics against the public SSE route
- `docs/usage/server-and-workers.md` — stream behavior per topology
- `knowledge/architecture/http/protocol-and-offload-modules.md` — `sse.rs` contract
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` — broker selection

Task t13 writes these.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R6.1 Wire | t01, t04 |
| R6.2 Hub | t02, t03 |
| R6.3 Binding | t05 |
| R6.4 Shared replay | t06, t07 |
| R6.5 Transport selection | t07, t08, t09 |
| R6.6 Consumers | t10, t11, t12 |
| R6.7 Evidence | t02, t05, t13, and each consumer task |
| Root edge case: multiple workers | t04, t09, t13 |
| Root edge case: non-Vertebra ASGI ingress | t07, t08 |

## 5. Implementation Plan

- [x] [f77a6fe2] t01 — Control frame wire and detach queue (tasks/t01-control-frame-wire.md)
- [x] [f77a6fe2] t02 — Scoped topics, byte framing, and replay (tasks/t02-hub-scoped-topics.md)
- [x] [f77a6fe2] t03 — Owner limits, eviction, and detach notices (tasks/t03-hub-limits-and-eviction.md)
- [x] [f77a6fe2] t04 — Dispatcher and server binding (tasks/t04-dispatcher-hub-binding.md)
- [x] [f77a6fe2] t05 — `_vertebra` binding and marker dispatch (tasks/t05-vertebra-sse-binding.md)
- [x] [fa1fc070] t06 — Capped append in cache stores (tasks/t06-capped-append-store.md)
- [x] [fa1fc070] t07 — Broker `attach` and capped replay (tasks/t07-broker-attach-and-capped-replay.md)
- [x] [fa1fc070] t08 — Hub broker and transport selection (tasks/t08-hub-stream-broker.md)
- [!] t09 — Shared mode for multi-ingress (tasks/t09-hub-shared-mode.md)
- [x] [fa1fc070] t10 — MCP streams on the hub (tasks/t10-mcp-streams-on-hub.md)
- [x] [6952595d] t11 — A2A streams on the hub (tasks/t11-a2a-streams-on-hub.md)
- [x] [fa1fc070] t12 — Controller turn streams on the hub (tasks/t12-controller-turn-streams.md)
- [x] [e99876d6] t13 — Real-server test, measurements, and docs (tasks/t13-real-server-evidence.md)

Order: t01 → t02 → t03 → t04 → t05 → t07 → t08 → t09 → t10 → t11 → t12 → t13. t06 touches only `vertebra/cache` and can run beside t01 through t05.

### Chapter Recovery Checkpoint

```bash
cd src/rs && cargo test -p vertebra-core sse_control && cargo test -p vertebra-http --test it sse_hub
cd src/rs && cargo clippy -p vertebra-core -p vertebra-http -p vertebra-py --features tls,compression -- -D warnings
make dev
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/framework/test_cache_store.py -q
uv run --no-sync ruff check src/py/vertebra/agent/core src/py/vertebra/cache src/py/vertebra/server/_dispatch.py
```

Run `make dev` only when Rust changed since the last build. The other commands finish in under 60 seconds on a warm build.

## 6. Current State & Remaining Plan Snapshot

Twelve of thirteen tasks are completed, in `f77a6fe2` (runtime), `fa1fc070` (Python brokers and consumers), `6952595d` (A2A v1.0 streams), `01537719` (relayed-event and drain fixes), and `e99876d6` (docs split). t04 `server_throughput` direct and adaptive dispatch match `dd43135e` within noise, and bridge dispatch reads 2.2 to 3.1 percent higher at the edge of noise. t09 is blocked: its shared-mode code and fake-store tests are landed and the caller cost is 0.65 µs per `publish` against a 2 µs bound, and the live Redis and Valkey run needs a running Docker or OrbStack, which this host does not have.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 7.
[^root]: [Root spec](../../spec.md), requirement R6 and section 2.2.
[^rust-sse]: `src/rs/vertebra-http/src/sse.rs` — `SseHub`, `SseTopicBuffer`, `SseEvent`.
[^stream-registry]: `src/rs/vertebra-http/src/dispatcher/streams.rs` — `ResponseStreamRegistry`.
[^topologies]: [Runtime topologies and Python embedding](../../../../knowledge/architecture/runtime/topologies-and-embedding.md).
[^ffi]: [FFI and GIL discipline](../../../../knowledge/patterns/rust/ffi-and-gil-discipline.md).
