---
type: Spec
flow_id: native-hot-paths
parent_flow: native-hot-paths
chapter_id: ch12-a2a-native-grpc
title: A2A gRPC on the native ingress
description: Add a trailer-emitting gRPC response contract to native routes and serve lf.a2a.v1.A2AService on the Vertebra ingress with Rust framing.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
has_chapters: false
depends_on_chapters: [ch04-a2a-request-path, ch06-native-sse-hub]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: 9cfb5a8a
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T04:10:00Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 13
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirement R12 and R13
  - id: grpc-knowledge
    resource: .agents/bundles/knowledge/domains/extensions/grpc.md
    title: gRPC services and wire framing
  - id: stream-registry
    resource: src/rs/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry
    title: Response stream registry and trailer delivery
  - id: stream-submit
    resource: src/rs/vertebra-py/src/transport.rs::ResponseSubmitter
    title: Stream frame submission for embedded and SHM topologies
  - id: native-dispatch
    resource: src/py/vertebra/server/_dispatch.py::_dispatch_special_return
    title: Native route return dispatch
  - id: a2a-grpc
    resource: src/py/vertebra/agent/a2a/grpc.py::register_a2a_grpc
    title: grpcio A2A binding
tags: [a2a, grpc, http2-trailers, rust-boundary, native-routes, ffi]
---
# A2A gRPC on the native ingress

<!-- truth: start -->
- Native routes cannot emit HTTP/2 trailers today. The transport below them can, in both topologies.
- `submit_stream_frame` with `STREAM_FLAG_TRAILERS` turns the frame headers into `Frame::trailers`. Only the ASGI mount path sets that flag.
- `_stream_async_iterable` and `_stream_sync_iterable` end native streams with `STREAM_FLAG_FINAL` and no trailers.
- The procedure gRPC route puts `grpc-status` in response headers of a unary reply. It sends no trailers.
- `grpc-timeout` is validated at the ingress and never enforced.
- Embedded workers learn of a closed stream on the next submit. SHM workers never learn of it.
- This chapter adds `GrpcResponseStream` in `_vertebra`. Rust frames messages, sends headers once, and sends trailers.
- A new route layer in `vertebra.extensions.grpc.routes` maps errors, deadlines, and client close onto that stream.
- `mount_a2a_grpc` registers all eleven `lf.a2a.v1.A2AService` methods as native `POST` routes.
- Python on the A2A path does `FromString`, `A2ARequestHandler`, and `SerializeToString` only.
- `A2ABindingsConfig.grpc_ingress` selects the ingress binding. `register_a2a_grpc` stays for hosts that run `grpc.aio.Server`.
- The current binding offers no reflection or health service, so none is added.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 What Changes

A2A gRPC shares the Vertebra listener, TLS, and worker pool instead of a second `grpc.aio.Server` port. [^research] Native routes gain a gRPC reply contract with trailers that other services can reuse. [^root-spec]

### 1.2 Verified State of Native gRPC

The gating question is settled by reading the code. Each row names the evidence.

| Capability | Today | Evidence |
| --- | --- | --- |
| LPM framing in Rust | Supported | `vertebra-http/src/grpc.rs::encode_grpc_frame`, `decode_grpc_frames`; `vertebra-py/src/msgspec_bridge.rs::pack_grpc_lpm_frame` |
| Unary request decode | Supported | `vertebra-py/src/request.rs::Request.decode_grpc`, `decode_grpc_frames` call protobuf `FromString` on the request slice |
| `application/grpc` detection | Supported | `vertebra-http/src/response.rs` computes `is_grpc`, rejects a bad `grpc-timeout`, a bad compression flag, and an oversized first frame with `build_grpc_trailers_only_response` |
| Trailers through the transport | Supported, both topologies | `vertebra-core/src/bridge.rs::ResponseStreamFrame.has_trailers`; `dispatcher/streams.rs::deliver`, `deliver_blocking`, `trailers`; `vertebra-py/src/transport.rs::submit_stream_frame_inner`, `submit_shm_stream_frames`, `for_each_stream_chunk` |
| Trailers from an ASGI mount | Supported | `vertebra-py/src/asgi.rs` handles `http.response.trailers`; `server/_asgi/_queues.py`; `extensions/grpc/__init__.py::GrpcServiceRegistry.handle_asgi`, `_send_trailers` |
| Trailers from a native route | Not supported | `server/_dispatch.py::_stream_async_iterable` and `_stream_sync_iterable` never set `STREAM_FLAG_TRAILERS`; `_extract_streaming_response` has no trailer field |
| Native unary gRPC reply | Headers only | `framework/_app.py::_register_procedure_and_mount` returns `Response.from_buffer` with `grpc-status` in headers |
| Native server-streaming gRPC | Not supported | `framework/procedures.py::_coerce_procedure_payload` decodes one frame; no native path frames a response stream |
| Deadline enforcement | Not supported | `response.rs` calls `parse_grpc_timeout` only to reject malformed values |
| Client close, embedded | Reported on next submit | `transport.rs::submit_stream_frame_inner` maps `StreamDelivery::Closed` to `ConnectionResetError` |
| Client close, SHM | Not reported | `submit_shm_stream_frames` returns no delivery state; `streams.rs::take_sender` drops the continuation |
| Cleartext HTTP/2 | Supported behind `VERTEBRA_H2C=1` | `vertebra-http/src/config.rs::enable_h2c_prior_knowledge`, `h2c.rs`, `server.rs` |
| Real gRPC peer test | grpcio server only | `tests/unit/agent/test_a2a_grpc_binding.py` |
| Live server harness | Exists, both topologies | `tests/integration/server/conftest.py::live_vertebra_server` |

`grpcio` 1.85 arrives with the `a2a` extra through `a2a-sdk[grpc,signing]` in `pyproject.toml`. `a2a.utils.errors`, `a2a.utils.proto_utils`, and `google.rpc` import without `grpc`.

### 1.3 Current grpcio Binding

`register_a2a_grpc` wraps the SDK `GrpcHandler` with `_ContextBuilder`. [^a2a-grpc] It registers eleven methods and no reflection or health service.

| Method | Kind | Request | Response |
| --- | --- | --- | --- |
| `SendMessage` | unary | `SendMessageRequest` | `SendMessageResponse` |
| `SendStreamingMessage` | server stream | `SendMessageRequest` | `StreamResponse` |
| `GetTask` | unary | `GetTaskRequest` | `Task` |
| `ListTasks` | unary | `ListTasksRequest` | `ListTasksResponse` |
| `CancelTask` | unary | `CancelTaskRequest` | `Task` |
| `SubscribeToTask` | server stream | `SubscribeToTaskRequest` | `StreamResponse` |
| `CreateTaskPushNotificationConfig` | unary | `TaskPushNotificationConfig` | `TaskPushNotificationConfig` |
| `GetTaskPushNotificationConfig` | unary | `GetTaskPushNotificationConfigRequest` | `TaskPushNotificationConfig` |
| `ListTaskPushNotificationConfigs` | unary | `ListTaskPushNotificationConfigsRequest` | `ListTaskPushNotificationConfigsResponse` |
| `GetExtendedAgentCard` | unary | `GetExtendedAgentCardRequest` | `AgentCard` |
| `DeleteTaskPushNotificationConfig` | unary | `DeleteTaskPushNotificationConfigRequest` | `google.protobuf.Empty` |

### 1.4 Knowledge and Skills

Read `knowledge/domains/extensions/grpc.md`, `knowledge/patterns/rust/ffi-and-gil-discipline.md`, `knowledge/architecture/http/protocol-and-offload-modules.md`, and `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`. [^grpc-knowledge] Use the `pyo3-bridge`, `http-ingress`, `runtime-ipc`, and `python-framework` skills under `.agents/skills/`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R12.1 Core codec**: The gRPC status, frame, percent-encoding, and timeout codec lives in `vertebra-core` so `vertebra-py` can use it.
- **R12.2 Response stream**: `_vertebra.GrpcResponseStream` frames messages and sends headers and trailers in Rust, in both topologies.
- **R12.3 Client close**: A producer learns that its response stream closed, in both topologies.
- **R12.4 Route layer**: Native gRPC routes map errors to trailers, enforce `grpc-timeout`, and stop on client close.
- **R12.5 A2A methods**: All eleven methods in section 1.3 are served as native routes with the same status mapping and metadata rules as the grpcio binding.
- **R12.6 Binding choice**: `A2ABindingsConfig.grpc_ingress` selects the ingress binding and the agent card advertises it.
- **R12.7 Evidence**: A grpcio client passes against a live Vertebra server in both topologies, and a benchmark records before and after numbers.
- **R12.8 Docs**: User docs and knowledge chapters describe the ingress binding.

### 2.2 Rust Contracts

`vertebra_core::grpc` (new module) owns `GRPC_HEADER_LEN`, `DEFAULT_MAX_GRPC_MESSAGE_SIZE`, `GrpcStatus`, `GrpcError`, `GrpcFrame`, `encode_grpc_frame`, `decode_grpc_frames`, `percent_encode_grpc_message`, `percent_decode_grpc_message`, and `parse_grpc_timeout`. `vertebra_http::grpc` re-exports them, as it already does for `FLAG_TRAILERS`, and keeps the `http`-typed builders.

`vertebra-py/src/grpc.rs` (new module) defines the FFI surface. The stub in `src/py/vertebra/_vertebra.pyi` reads:

```python
@final
class GrpcResponseStream:
    def __new__(
        cls,
        request_id: int,
        content_type: str = "application/grpc+proto",
        max_message_bytes: int = 4194304,
    ) -> GrpcResponseStream: ...
    def send(self, payload: Buffer, /) -> None: ...
    def reply(self, payload: Buffer, /) -> None: ...
    def finish(
        self,
        status: int = 0,
        message: str = "",
        details: Buffer | None = None,
    ) -> None: ...
    @property
    def request_id(self) -> int: ...
    @property
    def messages_sent(self) -> int: ...
    @property
    def finished(self) -> bool: ...
    @property
    def closed(self) -> bool: ...

def grpc_timeout_seconds(value: str) -> float: ...
```

| Call | Frames submitted | Raises |
| --- | --- | --- |
| `send` (first) | `STREAMING \| HEADERS_SENT`, headers `content-type`, body is one LPM frame | `ValueError` over `max_message_bytes`; `ConnectionResetError` when closed; `RuntimeError` after `finish` |
| `send` (later) | `STREAMING`, body is one LPM frame | same |
| `reply` | first `send`, then `finish(0)`, in one GIL-detached section | same |
| `finish` | headers frame when none was sent, then `STREAMING \| TRAILERS \| FINAL` with `grpc-status`, `grpc-message`, and `grpc-status-details-bin` | `RuntimeError` on a second call; never raises on a closed peer |
| `closed` | none in SHM; a zero-body `STREAMING` frame in embedded mode after headers | never |

An error before any message goes out as response headers followed by trailers. That shape is what `GrpcServiceRegistry.handle_asgi` already emits and what grpcio accepts.

All submits go through `ResponseSubmitter::submit_stream_frame_inner`, which already detaches the GIL and selects SHM or the embedded bridge. [^stream-submit] Framing copies the payload once into the frame buffer. `grpc-message` uses `percent_encode_grpc_message`. `details` is base64 encoded without padding.

### 2.3 Client Close Contract

`ResponseStreamRegistry` records the owning worker per stream through `set_worker`. [^stream-registry] When a stream is removed because its receiver dropped, the registry reports `(worker, request_id)` to a close sink.

| Topology | Path to the producer |
| --- | --- |
| Embedded | `GrpcResponseStream.closed` submits a zero-body frame; `deliver_blocking` returns `Closed` when `sender.is_closed()` |
| SHM | The supervisor writes the request id to a per-worker closed-stream ring; the worker drains it into a process-local set that `closed` and `send` consult |

The route layer polls `closed` from one re-armed `loop.call_later` timer per open stream. It is not checked per event.

### 2.4 Python Contracts

`vertebra.extensions.grpc.routes` (new module) exports:

```python
type GrpcUnaryCall[RequestT] = Callable[[RequestT, Request], Awaitable[Buffer]]
type GrpcStreamCall[RequestT] = Callable[[RequestT, Request], AsyncIterator[Buffer]]

def grpc_unary_route[RequestT](
    path: str, request_type: type[RequestT], call: GrpcUnaryCall[RequestT],
    *, max_message_bytes: int = 4194304,
) -> Route: ...

def grpc_stream_route[RequestT](
    path: str, request_type: type[RequestT], call: GrpcStreamCall[RequestT],
    *, max_message_bytes: int = 4194304, close_poll_seconds: float = 1.0,
) -> Route: ...
```

`GrpcError` gains a keyword `status_details: bytes | None = None`. `_dispatch_special_return` treats a returned `GrpcResponseStream` as an already submitted response. [^native-dispatch]

`vertebra.agent.a2a.grpc_routes` (new module) exports:

```python
def mount_a2a_grpc(
    app: App,
    handler: A2ARequestHandler,
    *,
    identity_source: IdentitySource | None = None,
    require_auth: bool = False,
) -> None: ...

def call_metadata(pairs: Iterable[tuple[str, str]]) -> CallMetadata: ...
```

`CallMetadata` is a `msgspec.Struct(frozen=True, gc=False)` with `headers: dict[str, str]`, `version: str`, `traceparent: str`, and `extensions: tuple[str, ...]`. `register_a2a_grpc` and `mount_a2a_grpc` both build it, so metadata rules cannot drift.

`A2ABindingsConfig` gains `grpc_ingress: bool = False` and `grpc_require_auth: bool = False`.

### 2.5 Caller to Collaborator Map

HTTP/2 `POST /lf.a2a.v1.A2AService/<Method>` → Rust router and body buffer → native route from `grpc_unary_route` or `grpc_stream_route` → `Request.decode_grpc(request_type, "proto")` → `A2ARequestHandler.on_*` → `SerializeToString` → `GrpcResponseStream.reply` or `send` and `finish` → `submit_stream_frame_inner` → `ResponseStreamRegistry` → `Frame::data` and `Frame::trailers`.

Streaming methods iterate `A2ARequestHandler.on_message_send_stream` and `on_subscribe_to_task`. Those wrap `A2AService.send_streaming_message` and `subscribe_to_task`, the same source the SSE bindings use after ch04 and ch06.

### 2.6 Status Mapping

| Source | `grpc-status` |
| --- | --- |
| `InvalidRequestError`, `InvalidParamsError`, `ContentTypeNotSupportedError` | 3 |
| `MethodNotFoundError`, `TaskNotFoundError` | 5 |
| `TaskNotCancelableError`, `PushNotificationNotSupportedError`, `UnsupportedOperationError`, `ExtendedAgentCardNotConfiguredError`, `ExtensionSupportRequiredError`, `VersionNotSupportedError` | 9 |
| `InternalError`, `InvalidAgentResponseError` | 13 |
| Other `A2AError` | 2 |
| Missing or unauthenticated identity with `require_auth` | 16 |
| `grpc-timeout` elapsed | 4 |
| Request decode failure | 3 |
| Message over `max_message_bytes` | 8 |
| Any other exception | 2, message is the exception type name |

Mapped A2A errors carry a `google.rpc.Status` with `ErrorInfo(reason=A2A_ERROR_REASONS[type], domain="a2a-protocol.org")`. `InvalidParamsError` with `data["errors"]` adds `validation_errors_to_bad_request`. The serialized status is the `details` argument of `finish`.

### 2.7 Edge Cases

| Case | Required behavior |
| --- | --- |
| No `a2a-version` metadata | `VersionNotSupportedError`, status 9, as today |
| Two `a2a-version` values | Version is empty, status 9, as today |
| Duplicate metadata key | Identity sees an empty value for that key, as `_ContextBuilder` does |
| `tenant` field with an unauthenticated caller | Status 3 from `A2ARequestHandler._context` |
| `GetTask` or `CancelTask` on another caller's task | Status 5 |
| Client closes mid-stream | Source iterator is closed within `close_poll_seconds`; no trailers are written |
| Deadline passes mid-stream | Status 4 trailers; source iterator is closed |
| Handler raises after messages were sent | Trailers carry the mapped status |
| `grpc_ingress` under the Litestar mount | `ValueError` at mount that names `register_a2a_grpc` |
| `grpc_ingress` false | No route is registered and no module from this chapter is imported |
| Free-threaded 3.14t and 3.15t | `GrpcResponseStream` state is atomic; the closed-stream set is behind a lock |

### 2.8 Alternatives Considered

Mounting `GrpcServiceRegistry.handle_asgi` already yields trailers, but Python frames every message and the ASGI scope is built per call. Subscribing gRPC streams to the ch06 SSE hub is rejected because hub frames are SSE JSON and gRPC needs protobuf messages.

## 3. Documentation & OKF Knowledge Plan

[5/5 files documented]

- `docs/usage/a2a-and-workflows.md` — ingress binding, `VERTEBRA_H2C=1` or TLS, and when to keep `register_a2a_grpc`
- `docs/usage/extensions.md` — `grpc_unary_route` and `grpc_stream_route`
- `knowledge/domains/extensions/grpc.md` — `GrpcResponseStream`, core codec location, native trailers
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` — A2A gRPC bindings
- `knowledge/architecture/http/protocol-and-offload-modules.md` — client close notice

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task |
| --- | --- |
| R12.1 | t01 |
| R12.2 | t02 |
| R12.3 | t03 |
| R12.4 | t04 |
| R12.5 | t05 |
| R12.6 | t06 |
| R12.7, R13 | t07 |
| R12.8 | t08 |

Brief section 13 has one finding and one gating check. The check is answered in section 1.2 and the finding maps to t02 through t07.

## 5. Implementation Plan

- [x] [f77a6fe2] native-hot-paths:ch12:t01 — Move the gRPC wire codec to vertebra-core (tasks/t01-core-grpc-codec.md)
- [x] [f77a6fe2] native-hot-paths:ch12:t02 — Add `GrpcResponseStream` and `grpc_timeout_seconds` (tasks/t02-grpc-response-stream.md)
- [x] [f77a6fe2] native-hot-paths:ch12:t03 — Report client close to stream producers (tasks/t03-stream-close-notice.md)
- [x] [9ca1c7e4] native-hot-paths:ch12:t04 — Add native gRPC route helpers (tasks/t04-native-grpc-routes.md)
- [x] [9ca1c7e4] native-hot-paths:ch12:t05 — Register A2A methods as native routes (tasks/t05-a2a-grpc-routes.md)
- [x] [9cfb5a8a] native-hot-paths:ch12:t06 — Select the ingress binding in config and card (tasks/t06-binding-selection.md)
- [x] [6952595d] native-hot-paths:ch12:t07 — Live grpcio test and latency benchmark (tasks/t07-live-test-and-benchmark.md)
- [x] [9ca1c7e4] native-hot-paths:ch12:t08 — Document the ingress binding (tasks/t08-docs-and-knowledge.md)

Tasks run in order. t07 and t08 touch separate files and can run together after t06.

### Chapter Recovery Checkpoint

Run these after `make dev`. Together they finish in under 60 seconds on a built tree.

```bash
cargo test -p vertebra-core grpc
cargo test -p vertebra-http grpc_wire
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/extensions/test_grpc_service.py src/py/tests/unit/agent/test_a2a_grpc_binding.py -q
uv run --no-sync ruff check src/py/vertebra/extensions/grpc src/py/vertebra/agent/a2a
```

## 6. Current State & Remaining Plan Snapshot

All eight tasks are completed, in `f77a6fe2`, `9ca1c7e4`, `6952595d` (webhook enqueue fix for the live suite), and `9cfb5a8a` (router path parameters in framework dispatch). t03 SHM `closed` reads 31 ns on a release build against a 200 ns bound. t04 `grpc_unary_route` costs 1.31 µs against 4.87 µs for `GrpcServiceRegistry.handle_asgi` with a native no-op sink on a release build. t06 plumbing reads 0.94 to 0.97 µs with a fresh `Request` against the 1.0 µs bound. t07 release-build ingress reads 39.2 to 39.4 µs per stream event against 58.4 to 58.5 µs for grpcio, and 358 to 372 µs unary p50 against 561 to 563 µs.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 13.
[^root-spec]: [Root spec](../../spec.md), requirements R12 and R13.
[^grpc-knowledge]: [gRPC services and wire framing](../../../../knowledge/domains/extensions/grpc.md).
[^stream-registry]: `src/rs/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry` — trailer delivery and stream removal.
[^stream-submit]: `src/rs/vertebra-py/src/transport.rs::ResponseSubmitter` — stream frame submission for both topologies.
[^native-dispatch]: `src/py/vertebra/server/_dispatch.py::_dispatch_special_return` — native route return dispatch.
[^a2a-grpc]: `src/py/vertebra/agent/a2a/grpc.py::register_a2a_grpc` — grpcio A2A binding.
