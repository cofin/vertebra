---
type: Spec
flow_id: native-hot-paths
parent_flow: native-hot-paths
chapter_id: ch04-a2a-request-path
title: A2A request path
description: Index the A2A task store, decode and encode A2A 1.0 JSON through ProtoJSON-shaped msgspec structs, make task streams event-driven, queue webhook delivery, memoize the agent card, and close stream buffers.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
has_chapters: false
depends_on_chapters: [ch01-protocol-naming, ch02-sse-framing-and-broker]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: fa1fc070
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T03:34:41Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 5
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirements R4 and R13
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: Value objects, serializers, and naming rules
  - id: a2a-tasks
    resource: src/py/vertebra/agent/a2a/tasks.py::A2ATaskStore
    title: Owner-scoped task and message reservation store
  - id: a2a-service
    resource: src/py/vertebra/agent/a2a/service.py::A2AService
    title: Task lifecycle, streams, and webhook dispatcher
  - id: a2a-routes
    resource: src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler
    title: JSON-RPC, HTTP+JSON, 0.3, and agent card routes
  - id: a2a-sdk
    resource: src/py/vertebra/agent/a2a/sdk.py::A2ARequestHandler
    title: Protobuf adapter shared with gRPC
  - id: native-dispatch
    resource: src/rs/vertebra-py/src/asgi.rs::drive_native_batch
    title: Inline first step of native async handlers
  - id: sse-broker
    resource: src/py/vertebra/agent/core/sse.py::SseStreamBroker
    title: Stream broker surface owned by ch02
tags: [a2a, performance, protojson, task-store, webhooks, sse]
---
# A2A request path

<!-- truth: start -->
A2A 1.0 JSON-RPC and HTTP+JSON requests decode into ProtoJSON-shaped msgspec structs and encode responses in one pass. Protobuf stays for gRPC, for non-canonical JSON input, and as the test oracle. The task store evicts, counts, and lists through ordered indexes. Task streams read the subscription queue and wake on settlement; a timed poll remains only for the cross-worker cache broker. Webhooks leave through a bounded background queue with pooled `httpx2` clients and a DNS validation cache. The agent card is built once per origin and answers `If-None-Match` before building. Replay buffers close when their task is evicted. `_enter_request_task` stays required for task-bound work and is skipped only for six HTTP+JSON read operations under stated conditions.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem and objective

`SendMessage` costs 471 µs on a small store and 11.6 ms at the default capacity. [^research] The cost comes from full-store scans, protobuf `json_format` round trips, polling, repeated event serialization, and inline webhook delivery. This chapter fixes items 1–13 and both correctness notes of brief section 5, which is root requirement R4. [^root-spec]

### 1.2 Baseline and names

Work starts after ch01 and ch02 complete. This spec uses the ch01 names: `_v03_path`, `_handle_v03`, `_v03_message`, `v03_card`, `_begin_message(v03=)`, `_deliver(v1=)`, `_V03_MEDIA_TYPES`, `A2ABindingsConfig.v03_path`, and `AgentPluginConfig.a2a_v03_only`.

### 1.3 Verified findings

Each finding was checked against `dd43135e`.

| Item | Confirmed in code | Task |
| --- | --- | --- |
| 1 | `_evict_expired`, `_make_space`, `_make_message_space` scan every record; `reserve` evicts, then `save` evicts again. [^a2a-tasks] | t02 |
| 2 | `_handle_rpc`, `_handle_rest`, `_execute`, `_event_to_wire`, `validate_proto_required_fields` run per JSON request. [^a2a-routes] [^a2a-sdk] | t03, t08, t10 |
| 3 | `_follow_frames` re-reads the replay buffer every 50 ms; `_await_message` sleeps 25 ms and scans. [^a2a-service] | t02, t05 |
| 4 | `_publish_event` encodes, decodes, and encodes; readers decode twice; `_event_frame` decodes bytes to `str`. | t05, t08, t10 |
| 5 | `_run_message` awaits `_dispatch_update` before and after the executor; `_deliver` resolves DNS and builds a client per event. | t06, t12 |
| 6 | No A2A code calls `close_session`. | t02, t05 |
| 7 | The card is built, signed, and hashed before `If-None-Match`; `register_in_discovery_cache` has test callers only. | t11 |
| 8 | `_observe_stream` uses a zero-buffer memory stream and one producer task per stream. | t08 |
| 9 | `list_tasks` scans the store, parses ISO timestamps per comparison, and sorts per call. | t02, t07 |
| 10 | The digest encodes, decodes, recurses through `_ordered_json`, and encodes again. | t01, t07 |
| 11 | The endpoint lowercases headers twice, builds a scope per request, and scans up to 24 compiled patterns. | t09 |
| 12 | `_handle_v03` decodes the body and `handle_payload` decodes it again; `CacheA2ATaskStore.save` reads and rewrites an unbounded owner list. | t07, t09 |
| 13 | `_prune_streams` scans all queued turns on `turns_async` and `get_turn_stream`. | t04 |
| Correctness | `_handle_v03` writes `lastEventId` into the decoded `params`. | t09 |
| Correctness | `_follow_frames` with an empty cursor returns every retained frame, including frames of earlier messages. | t05 |

### 1.4 Knowledge and skills

Read `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, `knowledge/patterns/python/hot-path-and-async-dispatch.md`, and `knowledge/patterns/python/serialization-and-utils.md`. Use `.agents/skills/python-framework` and `.agents/skills/review-performance`. [^guidelines]

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Rules for every task

- No inline `#` comments in Python; use Google-style docstrings and PEP 585/604/695 types.
- JSON goes through `vertebra.utils.serializers`; never call `msgspec.json` or `json` directly outside that package.
- Value objects are `msgspec.Struct(frozen=True, gc=False)`.
- Names state the domain role. No `Vertebra*` or `Native*` prefix, no alias, and no `legacy`, `fallback`, `compat`, or `modern` name for a supported protocol version.
- New HTTP code imports `httpx2`, never `httpx`.
- Publish and subscribe only through the broker methods listed in 2.7.

### 2.2 Sorted-order JSON encode (shared contract)

```python
def encode_json_sorted(data: Any) -> bytes:
    """Encode data to UTF-8 JSON with mapping keys and struct fields in sorted order."""
```

It lives in `vertebra/utils/serializers/_json.py` and is exported from `vertebra.utils.serializers`. It uses a second `msgspec.json.Encoder` on `JSONSerializer` built with `order="sorted"` and the same `enc_hook`. Output for a `dict` equals `encode_json_bytes` of the recursively key-sorted `dict`. ch03 and `AgentCardSigner` consume it.

### 2.3 Task store contract

`A2ATaskStore` in `agent/a2a/tasks.py` keeps its current public methods and adds these.

```python
type SettlementListener = Callable[[Task], None]
type EvictionListener = Callable[[str], None]

class A2ATaskStore:
    atomic_operations = True
    blocking_io = False
    settlement_notifications = True

    def next_event_id(self, task_id: str) -> str: ...
    def watch_settlement(
        self, task_id: str, owner_id: str, listener: SettlementListener, *, next_message: bool = False
    ) -> None: ...
    def unwatch_settlement(self, task_id: str, listener: SettlementListener) -> None: ...
    def add_eviction_listener(self, listener: EvictionListener) -> None: ...
    def remove_eviction_listener(self, listener: EvictionListener) -> None: ...
    def task_page(
        self,
        owner_id: str,
        *,
        context_id: str | None = None,
        status: TaskState | None = None,
        not_before: datetime | None = None,
        before: tuple[datetime, str] | None = None,
        limit: int,
    ) -> tuple[tuple[Task, ...], int]: ...
```

- `next_event_id(task_id)` returns `evt-<n>` with `n` counted per task from 1. The counter is dropped when the task is evicted.
- `watch_settlement` calls the listener once when `finish` or `cancel` settles the task. It calls it at once when the task has no active message, unless `next_message` is set; then it waits for the next `finish` of a later message or a `cancel`. Listeners run outside the store lock.
- Eviction listeners receive each task id removed by expiry or by capacity, outside the lock.
- `task_page` returns up to `limit` tasks ordered by `(status timestamp, task_id)` descending, and the count of all tasks that pass the filters. `before` is an exclusive upper bound.
- `settlement_notifications` is `False` on a store whose settlements can happen in another process. `blocking_io` is `True` on a store that does network I/O.

Internal indexes: an insertion-ordered map of evictable task ids, an insertion-ordered map of settled message keys, an owner-to-task-ids map, and a per-owner list of `(timestamp, task_id)` keys kept sorted with `bisect`. Expiry and capacity eviction pop from the front of the ordered maps. The status timestamp is parsed once per save.

### 2.4 ProtoJSON wire structs

`agent/a2a/wire.py` is new and imports no `a2a` or `google.protobuf` module. Every struct uses this base.

```python
class WireShapeError(ValueError):
    """Value is outside the direct ProtoJSON path; the caller uses the protobuf path."""

class _Wire(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True, rename="camel", forbid_unknown_fields=True): ...

type NonEmpty = Annotated[str, msgspec.Meta(min_length=1)]
type Int32 = Annotated[int, msgspec.Meta(ge=-(2**31), le=2**31 - 1)]
type RoleName = Literal["ROLE_USER", "ROLE_AGENT"]
type StateName = Literal[
    "TASK_STATE_SUBMITTED", "TASK_STATE_WORKING", "TASK_STATE_COMPLETED", "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED", "TASK_STATE_INPUT_REQUIRED", "TASK_STATE_REJECTED", "TASK_STATE_AUTH_REQUIRED",
]
```

| Struct | Fields (Python names; wire names are camelCase) |
| --- | --- |
| `PartJson` | `text: str \| UnsetType = UNSET`, `raw: str \| UnsetType = UNSET`, `url: str \| UnsetType = UNSET`, `data: Any = UNSET`, `metadata: dict[str, Any] \| None = None`, `filename: str = ""`, `media_type: str = ""` |
| `MessageJson` | `message_id: NonEmpty`, `role: RoleName`, `parts: tuple[PartJson, ...]` (min length 1), `context_id: str = ""`, `task_id: str = ""`, `metadata`, `extensions: tuple[str, ...] = ()`, `reference_task_ids: tuple[str, ...] = ()` |
| `TaskStatusJson` | `state: StateName`, `message: MessageJson \| None = None`, `timestamp: str = ""` |
| `ArtifactJson` | `artifact_id: NonEmpty`, `parts`, `name: str = ""`, `description: str = ""`, `metadata`, `extensions` |
| `TaskJson` | `id: NonEmpty`, `status: TaskStatusJson`, `context_id: str = ""`, `artifacts: tuple[ArtifactJson, ...] = ()`, `history: tuple[MessageJson, ...] = ()`, `metadata` |
| `StatusUpdateJson` | `task_id`, `status`, `context_id: str = ""`, `metadata` |
| `ArtifactUpdateJson` | `task_id`, `artifact`, `context_id: str = ""`, `append: bool = False`, `last_chunk: bool = False`, `metadata` |
| `StreamResponseJson` | `task`, `message`, `status_update`, `artifact_update`, each `\| None = None` |
| `SendMessageResponseJson` | `task: TaskJson \| None = None`, `message: MessageJson \| None = None` |
| `AuthenticationJson` | `scheme: NonEmpty`, `credentials: str = ""` |
| `PushConfigJson` | `url: NonEmpty`, `tenant: str = ""`, `id: str = ""`, `task_id: str = ""`, `token: str = ""`, `authentication: AuthenticationJson \| None = None` |
| `SendConfigurationJson` | `accepted_output_modes: tuple[str, ...] = ()`, `task_push_notification_config: PushConfigJson \| None = None`, `history_length: Int32 \| None = None`, `return_immediately: bool = False` |
| `SendMessageParams` | `message: MessageJson`, `tenant: str = ""`, `configuration: SendConfigurationJson \| None = None`, `metadata` |
| `GetTaskParams` | `id: NonEmpty`, `tenant`, `history_length: Int32 \| None = None` |
| `ListTasksParams` | `tenant`, `context_id: str = ""`, `status: StateName \| Literal["TASK_STATE_UNSPECIFIED"] = "TASK_STATE_UNSPECIFIED"`, `page_size: Int32 \| None = None`, `page_token: str = ""`, `history_length: Int32 \| None = None`, `status_timestamp_after: str \| None = None` (passed through `wire_timestamp`; a refusal sends the request through protobuf), `include_artifacts: bool = False` |
| `CancelTaskParams` | `id: NonEmpty`, `tenant`, `metadata` |
| `SubscribeToTaskParams` | `id: NonEmpty`, `tenant` |
| `PushConfigSelector` | `task_id: NonEmpty`, `id: NonEmpty`, `tenant` |
| `ListPushConfigsParams` | `task_id: NonEmpty`, `tenant`, `page_size: Int32 = 0`, `page_token: str = ""` |
| `ExtendedCardParams` | `tenant: str = ""` |
| `ListTasksResponseJson` | `tasks: tuple[TaskJson, ...] = ()`, `next_page_token: str = ""`, `page_size: int = 0`, `total_size: int = 0` |
| `ListPushConfigsResponseJson` | `configs: tuple[PushConfigJson, ...] = ()`, `next_page_token: str = ""` |
| `RpcEnvelope` | `jsonrpc: Literal["2.0"]`, `method: str`, `id: str \| int \| None \| UnsetType = UNSET`, `params: msgspec.Raw = msgspec.Raw(b"{}")` (not camel-renamed, unknown fields allowed) |

Converters and encoders:

```python
def message_from_wire(value: MessageJson) -> models.Message: ...
def send_options_from_wire(params: SendMessageParams) -> models.A2ASendOptions: ...
def push_config_from_wire(value: PushConfigJson) -> models.PushNotificationConfig: ...
def state_from_wire(value: str) -> models.TaskState | None: ...
def message_to_wire(message: models.Message) -> MessageJson: ...
def task_to_wire(task: models.Task) -> TaskJson: ...
def event_to_wire(event: models.Message | models.A2ATaskEvent) -> StreamResponseJson: ...
def push_config_to_wire(config: models.TaskPushNotificationConfig, tenant: str) -> PushConfigJson: ...
def task_page_to_wire(page: models.A2ATaskPage) -> ListTasksResponseJson: ...
def push_page_to_wire(page: models.A2APushConfigPage, tenant: str) -> ListPushConfigsResponseJson: ...
def wire_timestamp(value: str) -> str: ...
def encode_stream_event(event: models.Message | models.A2ATaskEvent) -> bytes: ...
```

Decision rule: `wire.py` never guesses. Input or values it cannot map exactly raise `msgspec.ValidationError` or `WireShapeError`, and the caller takes the protobuf path.

### 2.5 Wire compatibility proof

A2A 1.0.1 ProtoJSON compatibility is proven in `src/py/tests/unit/agent/test_a2a_wire.py` against the protobuf path, with golden fixtures in `src/py/tests/unit/agent/fixtures/a2a_protojson.json`.

| Check | Fixture kind | Assertion |
| --- | --- | --- |
| Decode equality | canonical request JSON per operation | struct decode then `*_from_wire` equals `ParseDict` then the `sdk.py` `_*_from_wire` converters |
| Encode equality | model values per response type | `decode_json(wire encode)` equals `decode_json(encode_json_bytes(MessageToDict(protobuf)))` and equals the stored golden JSON |
| Timestamp form | timestamp strings | `wire_timestamp(x)` equals `Timestamp.FromJsonString(x)` then `ToJsonString()`, or raises `WireShapeError` |
| No silent divergence | non-canonical but valid ProtoJSON (snake_case keys, numeric enums, string numbers, `null` scalars, URL-safe base64) | direct decode raises; the protobuf path accepts |
| No widened acceptance | inputs `ParseDict` or `validate_proto_required_fields` rejects | direct decode raises |
| Normalized retry | the non-canonical set | `MessageToDict(ParseDict(x))` converts into the same struct and equals the protobuf result |

Stated differences: integers above 2^53 inside `metadata` and `data` keep full precision on the direct path, where protobuf `Struct` rounds them to doubles. Comparison is on decoded JSON values, so `1` equals `1.0`.

Request flow for JSON-RPC and HTTP+JSON: direct decode; on `ValidationError` or `WireShapeError`, `ParseDict`, `validate_proto_required_fields`, `MessageToDict`, and convert into the same params struct; then one execution through the model operations in 2.6. Response flow: direct encode; on `WireShapeError`, encode the same result through the protobuf converters. An operation never runs twice.

### 2.6 Model operations and streams

`A2ARequestHandler` in `agent/a2a/sdk.py` exposes transport-neutral operations. The `on_*` protobuf methods remain for gRPC and call them.

```python
class A2ACall(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    headers: Mapping[str, str]
    transport: str
    context: AgentContext | None = None
    load_context: Callable[[], Awaitable[AgentContext]] | None = None
    tenant: str = ""
    requested_extensions: frozenset[str] = frozenset()

class A2AEventStream(AsyncIterator[models.Message | models.A2ATaskEvent]):
    async def __anext__(self) -> models.Message | models.A2ATaskEvent: ...
    async def aclose(self) -> None: ...

class A2ARequestHandler(RequestHandler):
    async def send(self, call: A2ACall, message: models.Message, options: models.A2ASendOptions, *, field_tenant: str = "") -> models.Task | models.Message: ...
    async def open_send_stream(self, call: A2ACall, message: models.Message, options: models.A2ASendOptions, *, field_tenant: str = "") -> A2AEventStream: ...
    async def open_task_stream(self, call: A2ACall, task_id: str, *, field_tenant: str = "") -> A2AEventStream: ...
    async def task(self, call: A2ACall, task_id: str, *, history_length: int | None = None, field_tenant: str = "") -> models.Task: ...
    async def tasks(self, call: A2ACall, *, context_id: str | None, status: models.TaskState | None, page_size: int, page_token: str | None, history_length: int | None, include_artifacts: bool, status_timestamp_after: str | None, field_tenant: str = "") -> models.A2ATaskPage: ...
    async def cancel(self, call: A2ACall, task_id: str, *, field_tenant: str = "") -> models.Task: ...
    async def create_push_config(self, call: A2ACall, task_id: str, config: models.PushNotificationConfig, *, config_id: str | None = None, field_tenant: str = "") -> models.TaskPushNotificationConfig: ...
    async def push_config(self, call: A2ACall, task_id: str, config_id: str, *, field_tenant: str = "") -> models.TaskPushNotificationConfig: ...
    async def push_configs(self, call: A2ACall, task_id: str, *, page_size: int, page_token: str | None, field_tenant: str = "") -> models.A2APushConfigPage: ...
    async def delete_push_config(self, call: A2ACall, task_id: str, config_id: str, *, field_tenant: str = "") -> None: ...
    async def extended_card(self, call: A2ACall) -> proto.AgentCard: ...
```

Each operation runs the version check, required-extension check, tenant authorization, capability check, input-mode check, the `a2a` RPC span, and the service error mapping. Messages with a role other than `user` or with no parts raise `InvalidParamsError` there.

`open_*` validates, begins the message or subscription, and returns a stream whose first `__anext__` yields the task snapshot without suspending. `A2AEventStream` owns the RPC span through one `contextvars.Context`: a short setup task created with `context=` enters the span and runs setup, and `aclose` exits it with `Context.run`. No per-stream producer task and no memory stream remain.

### 2.7 Broker surface used by A2A

A2A and the chat controller call only `publish`, `follow`, `subscribe`, `replay_after`, `areplay_after`, `replay_after_checked`, `areplay_after_checked`, `disconnect`, and `close_session` on the ch02 broker. Event-loop callers use the `areplay_*` reads, which run network-backed cache reads on a worker thread. [^sse-broker] ch06 can swap the broker without touching A2A logic. A2A needs three guarantees from ch02:

- `SseFrame` takes the JSON payload as bytes and frames it without a `str` round trip.
- A subscriber either receives every frame published after it subscribed or can detect the loss.
- `close_session` releases the replay buffer for one topic.

A2A does not rely on the second guarantee alone. Per-task contiguous event ids let a reader detect a gap and re-read `replay_after_checked` once.

### 2.8 Event-driven streams

- Local mode applies when the broker is not a `CacheSseStreamBroker`. The reader yields frames from the subscription queue. A settlement listener cancels the pending receive through an `anyio.CancelScope` on the reader's loop. The reader then drains the queue and reads the store once.
- Shared mode applies to `CacheSseStreamBroker`. The reader keeps the 50 ms replay poll, because frames published by another worker never reach the local queue.
- `_await_message` awaits the running job when it is on the same loop. Otherwise it waits on an `asyncio.Event` set by a settlement listener. It re-checks every 25 ms only when `settlement_notifications` is `False`.
- Readers take frames only from the subscription snapshot and the queue, so an empty cursor never replays frames of an earlier message.
- A per-service map of recent event id to model, capped at 1,024 entries, removes the decode for in-process readers.

### 2.9 Webhook delivery

`PushNotificationDispatcher` keeps `dispatch` as the awaited direct path and adds a queue.

```python
class PushNotificationDispatcher:
    def __init__(self, allow_insecure_webhooks: bool = False, *, http_client: httpx2.AsyncClient | None = None,
                 transport: httpx2.AsyncBaseTransport | None = None, store: SyncCacheStore | None = None,
                 cache_url: str | None = None, key_prefix: str = "vtb:a2a:push:", ttl_seconds: float | None = 86400.0,
                 max_pending: int = 1024, delivery_shards: int = 4, dns_ttl_seconds: float = 60.0) -> None: ...
    def enqueue(self, task_id: str, event: A2ATaskUpdate, *, owner_id: str) -> bool: ...
    async def drain(self) -> None: ...
    async def aclose(self, *, timeout: float = 5.0) -> None: ...
    @property
    def dropped(self) -> int: ...
```

- `enqueue` never suspends. It appends to the shard chosen by `task_id` and starts that shard's drain task when none runs. Events of one task are delivered in order.
- A full queue drops the new event, increments `dropped`, and logs one warning per second at most. `enqueue` returns `False`.
- Queue state and clients are kept per running event loop and guarded by a lock for free-threaded builds.
- One private accessor `_client(scheme, host, port)` returns the pooled client. It holds at most 64 clients in LRU order, one per webhook host, so a pooled TLS connection never serves a different SNI host. ch07 replaces this accessor's body with the native client.
- `validate_webhook_url` results are cached for `dns_ttl_seconds` in a 1,024-entry LRU. Delivery connects to the cached validated address. Failures are cached for 10 seconds.
- `aclose` stops intake, drains until the timeout, cancels remaining drain tasks, and closes the clients it built. `A2AService.aclose` awaits it for a dispatcher the service built.

### 2.10 Agent card

`A2AHttpHandler` memoizes `(bytes, etag)` per `(origin, extended flag, registry generation)` in a 64-entry LRU. A registry listener bumps the generation. A request whose `If-None-Match` matches the memoized ETag returns 304 without building, signing, or hashing. `register_in_discovery_cache(cache)` keeps its signature and reads the memo; ch09 calls it at mount for a fixed origin.

### 2.11 `_enter_request_task` result

The `asyncio.sleep(0)` is required. `drive_native_batch` steps each native handler coroutine once with `PyIter_Send` outside any task, and wraps it in a task only after its first suspension. [^native-dispatch] Before that suspension the handler has no current task, and a `ContextVar` set there is reset later in a different `Context`.

The yield must stay before any of these: `anyio.to_thread.run_sync`, `anyio` cancel scopes, `asyncio.shield`, `asyncio.timeout`, `asyncio.current_task`, a user-supplied awaitable, and any `ContextVar` binding held across a suspension, such as `bind_agent_context` or a telemetry span.

Narrowing in A2A: the endpoint skips the yield only when all of these hold.

- The request is HTTP+JSON, where the path names the operation before the body is read. JSON-RPC and 0.3 requests always yield.
- The operation is `GetTask`, `ListTasks`, `GetTaskPushNotificationConfig`, `ListTaskPushNotificationConfigs`, `DeleteTaskPushNotificationConfig`, or `GetExtendedAgentCard`.
- `AgentContext.current()` is bound, or no identity source is configured.
- `A2ABindingsConfig.authorize_tenant` is `None`.
- The task store has `blocking_io == False`.

`_enter_request_task` keeps its name and location in `agent/a2a/routes.py`. ch03 applies the same rule to MCP: keep the yield for `tools/call`, task, session, and stream requests, and skip it only for requests that finish without a task-bound primitive or user awaitable.

### 2.12 Edge cases

| Case | Behavior |
| --- | --- |
| Capacity reached with every task active | `UNSUPPORTED_OPERATION`, as today |
| Reader subscribes after the task settled | One synthesized final status event, then end |
| Reader slower than the queue and replay window | `INTERNAL_ERROR` naming the replay window, with `taskId` and `state` |
| Webhook host resolves to a blocked address after caching | Delivery uses only the cached validated address; revalidated after the TTL |
| Two webhook hosts on one address | Separate pooled clients |
| Service handle B cancels a task run by handle A | A's readers receive the cancel frame; B's readers end on the settlement wake |
| Free-threaded build | Store indexes, the event memo, and dispatcher state mutate under a lock |
| A2A disabled | No listener, queue, or memo is created |

### 2.13 Alternatives considered

A Rust task store was rejected: the store holds Python `Task` structs and the brief draws no Rust boundary in section 5. Dropping protobuf entirely was rejected: gRPC needs it, and it is the oracle and the path for non-canonical input.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

- `docs/usage/a2a-and-workflows.md` — webhook delivery is queued and best-effort; `PushNotificationDispatcher.drain` and `aclose`; `httpx2` types.
- `docs/reference/agent.md` — `encode_json_sorted`, the dispatcher parameters, and the task store attributes.
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` — direct ProtoJSON structs with protobuf for gRPC, event-driven streams, the `_enter_request_task` rule, and replay buffer cleanup.

t12 writes the three updates after the code tasks land.

## 4. Requirement-to-Task Traceability Matrix

| Brief item | Tasks |
| --- | --- |
| 1 Store eviction scans | t02 |
| 2 Protobuf JSON round trips | t03, t08, t10 |
| 3 Polling streams and waits | t02, t05 |
| 4 Repeated event serialization | t05, t08, t10 |
| 5 Webhook delivery | t06, t12 |
| 6 Replay buffer leak | t02, t05 |
| 7 Agent card per GET | t11 |
| 8 `_observe_stream` | t08 |
| 9 `list_tasks` scan and sort | t02, t07 |
| 10 Idempotency digest | t01, t07 |
| 11 Route plumbing | t09 |
| 12 0.3 double decode and cache store | t07, t09 |
| 13 Controller prune scan | t04 |
| Correctness: mutated params | t09 |
| Correctness: empty cursor | t05 |
| `_enter_request_task` | t09 |
| R13 evidence | every task |

## 5. Implementation Plan

- [x] [b45d97e1] t01 — Sorted-order JSON encode and card signing (tasks/t01-sorted-json-encode.md)
- [x] [b45d97e1] t02 — Task store indexes and listeners (tasks/t02-task-store-indexes.md)
- [x] [60b84ac5] t03 — ProtoJSON wire structs and golden fixtures (tasks/t03-protojson-wire-structs.md)
- [x] [60b84ac5] t04 — Chat controller stream expiry order (tasks/t04-controller-stream-expiry.md)
- [x] [fa1fc070] t05 — Event-driven task streams and buffer cleanup (tasks/t05-event-driven-task-streams.md)
- [x] [60b84ac5] t06 — Webhook delivery queue and pooled clients (tasks/t06-webhook-delivery-queue.md)
- [x] [60b84ac5] t07 — Digest, task listing, and 0.3 store costs (tasks/t07-service-request-costs.md)
- [x] [60b84ac5] t08 — Model operations and single-owner streams (tasks/t08-sdk-model-operations.md)
- [x] [1e87eea3] t09 — Route plumbing and request-task rule (tasks/t09-route-request-plumbing.md)
- [x] [9855de07] t10 — JSON bindings on wire structs (tasks/t10-json-bindings-on-wire-structs.md)
- [x] [60b84ac5] t11 — Agent card memo and early 304 (tasks/t11-agent-card-memo.md)
- [x] [60b84ac5] t12 — Plugin lifecycle and documentation (tasks/t12-plugin-lifecycle-and-docs.md)

### Task order

| Task | Depends on | Production files |
| --- | --- | --- |
| t01 | none | `utils/serializers/_json.py`, `utils/serializers/__init__.py`, `agent/a2a/signing.py` |
| t02 | none | `agent/a2a/tasks.py` |
| t03 | none | `agent/a2a/wire.py` |
| t04 | none | `agent/controller.py` |
| t05 | t02 | `agent/a2a/service.py` |
| t06 | t01, t05 | `agent/a2a/service.py` |
| t07 | t01, t02, t06 | `agent/a2a/service.py` |
| t08 | t03, t07 | `agent/a2a/sdk.py` |
| t09 | t07 | `agent/a2a/routes.py` |
| t10 | t03, t08, t09 | `agent/a2a/routes.py` |
| t11 | t10 | `agent/a2a/routes.py` |
| t12 | t06, t11 | `agent/plugin.py`, docs, knowledge |

t01 through t04 run in parallel. t08 and t09 run in parallel. `service.py` and `routes.py` tasks run in sequence. t06 waits for t01 because both edit `test_a2a_protocol.py`.

### Chapter Recovery Checkpoint

```bash
make lint-all
uv run --no-sync pytest src/py/tests/unit/test_utils_json.py src/py/tests/unit/agent/test_a2a_task_store.py src/py/tests/unit/agent/test_a2a_wire.py src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_sdk.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_grpc_binding.py -q
```

No Rust file changes in this chapter, so `make dev` is not needed.

## 6. Current State & Remaining Plan Snapshot

All twelve tasks are completed. The A2A request path is in `b45d97e1`, `60b84ac5`, and `1e87eea3`; the RPC span cost is in `ce1bae3b` and `9855de07`; event publication moves to the native hub in `fa1fc070` (ch06), which meets the t05 5× publish target. The residual t09 plumbing target (1.11 µs against 1.0 µs) needs router-matched path parameters on `Request`, which ch12 t06 owns.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 5.
[^root-spec]: [Root spec](../../spec.md), requirements R4 and R13.
[^guidelines]: [Product and engineering guidelines](../../../../product/product-guidelines.md).
[^a2a-tasks]: `src/py/vertebra/agent/a2a/tasks.py::A2ATaskStore` — task and message reservation store.
[^a2a-service]: `src/py/vertebra/agent/a2a/service.py::A2AService` — task lifecycle, streams, and webhook dispatcher.
[^a2a-routes]: `src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler` — HTTP bindings and agent card.
[^a2a-sdk]: `src/py/vertebra/agent/a2a/sdk.py::A2ARequestHandler` — protobuf adapter shared with gRPC.
[^native-dispatch]: `src/rs/vertebra-py/src/asgi.rs::drive_native_batch` — steps native handler coroutines inline before creating a task.
[^sse-broker]: `src/py/vertebra/agent/core/sse.py::SseStreamBroker` — broker surface owned by ch02.
