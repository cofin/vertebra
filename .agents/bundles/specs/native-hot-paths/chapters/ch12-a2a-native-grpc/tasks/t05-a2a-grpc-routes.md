---
type: Task
id: native-hot-paths:ch12:t05
chapter_id: ch12-a2a-native-grpc
title: Register A2A methods as native routes
description: Add mount_a2a_grpc, which serves all eleven lf.a2a.v1.A2AService methods through the native gRPC route helpers with the grpcio binding's metadata, identity, and status rules.
status: draft
state: completed
priority: high
verification_strategy: stream-sink-unit-tests-against-real-service
worksheet_format: full
depends_on: ["native-hot-paths:ch12:t04"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - src/py/vertebra/agent/a2a/grpc.py
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/core/identity.py
  - src/py/vertebra/agent/core/context.py
  - src/py/vertebra/extensions/grpc/routes.py
  - src/py/tests/unit/agent/test_a2a_grpc_binding.py
files:
  - src/py/vertebra/agent/a2a/grpc_routes.py
  - src/py/vertebra/agent/a2a/grpc.py
tests:
  - src/py/tests/unit/agent/test_a2a_grpc_binding.py
estimated_loc: 280
plan_revision: 1
plan_commit: null
commit: 9ca1c7e4
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
    title: Chapter spec sections 1.3, 2.4, 2.6, and 2.7
tags: [a2a, grpc, native-routes, identity]
---
# Register A2A methods as native routes

## Objective & Scope Boundary

Serve the eleven methods in chapter spec section 1.3 from native routes. Per call, Python decodes one protobuf, calls one `A2ARequestHandler` method, and serializes the result. `register_a2a_grpc` keeps its signature and behavior. This task does not edit `sdk.py`, `routes.py`, or `plugin.py`; t06 wires configuration. Contracts are fixed in the chapter spec. [^chapter-spec]

Use the post-ch01 names when reading the A2A package: `v03_path`, `_V03_MEDIA_TYPES`, and the rest of brief section 2.

## Bounded Read Manifest

- `grpc.py` — `_ContextBuilder.build` is the behavior to preserve.
- `sdk.py` — `A2ARequestHandler._context`, the eleven `on_*` methods, `AGENT_CONTEXT_LOADER`, `TRANSPORT`, `WireEvent`.
- `routes.py` — `A2AHttpHandler.request_context` for how the HTTP bindings read the peer address after ch04.
- Installed SDK: `a2a/server/request_handlers/grpc_handler.py` for `_ERROR_CODE_MAP` and `abort_context`; `a2a/utils/errors.py` for `A2A_ERROR_REASONS`; `a2a/utils/proto_utils.py` for `to_stream_response` and `validation_errors_to_bad_request`.

## Symbol & Signature Contracts

`grpc_routes.py` exports `mount_a2a_grpc`, `call_metadata`, and `CallMetadata` with the signatures in chapter spec section 2.4. It imports `a2a`, `google.protobuf`, and `google.rpc`, and never `grpc`.

`call_metadata(pairs)` reproduces `_ContextBuilder.build`:

- `headers[key]` is the value, or `""` when the key appears more than once.
- `version` is the single `a2a-version` value, or `""` when there are zero or several.
- `extensions` collects every `a2a-extensions` value.
- `traceparent` is `headers.get("traceparent", "")`.

`grpc.py` calls `call_metadata` with the string pairs of `context.invocation_metadata()` and drops its own loop.

Private helpers in `grpc_routes.py`:

```python
def _call_context(request: Request, identity_source: IdentitySource | None, require_auth: bool) -> ServerCallContext: ...
def _status_error(error: A2AError) -> GrpcError: ...
def _unary[RequestT, ResponseT: ProtobufMessage](
    path: str,
    request_type: type[RequestT],
    invoke: Callable[[RequestT, ServerCallContext], Awaitable[ResponseT]],
    identity_source: IdentitySource | None,
    require_auth: bool,
) -> Route: ...
def _stream[RequestT](
    path: str,
    request_type: type[RequestT],
    invoke: Callable[[RequestT, ServerCallContext], AsyncIterator[WireEvent]],
    identity_source: IdentitySource | None,
    require_auth: bool,
) -> Route: ...
```

- `_call_context` builds `CallMetadata` from `request.headers.items()`. State is `{"headers": {"a2a-version": version, "traceparent": traceparent}, AGENT_CONTEXT_LOADER: load_context, TRANSPORT: "grpc"}`. `requested_extensions` comes from `get_requested_extensions(list(extensions))`. `tenant` is set from the decoded request's `tenant` field, as `GrpcHandler._build_call_context` does.
- `load_context` resolves `IdentityRequest(headers=metadata.headers, peer=peer)` through `resolve_async` or `anyio.to_thread.run_sync`. With `require_auth` and no authenticated identity it raises `GrpcError(GrpcStatus.UNAUTHENTICATED, "Valid credentials are required")`. It returns `AgentContext(identity=identity)`.
- The peer address is read only when `identity_source` is set, through the same accessor `A2AHttpHandler.request_context` uses after ch04.
- `_status_error` applies the table in chapter spec section 2.6 and packs `google.rpc.Status` into `status_details`.
- `_unary` wraps `invoke` so `A2AError` becomes `_status_error(error)`, serializes with `SerializeToString`, and returns `grpc_unary_route(...)`.
- `_stream` yields `to_stream_response(event).SerializeToString()` per event and returns `grpc_stream_route(...)`.

Method wiring, all under `/lf.a2a.v1.A2AService/`:

| Method | Handler call | Result shaping |
| --- | --- | --- |
| `SendMessage` | `on_message_send` | `SendMessageResponse(task=...)` for a `Task`, else `SendMessageResponse(message=...)` |
| `SendStreamingMessage` | `on_message_send_stream` | `to_stream_response` |
| `GetTask` | `on_get_task` | `TaskNotFoundError` when falsy |
| `ListTasks` | `on_list_tasks` | as returned |
| `CancelTask` | `on_cancel_task` | `TaskNotFoundError` when falsy |
| `SubscribeToTask` | `on_subscribe_to_task` | `to_stream_response` |
| `CreateTaskPushNotificationConfig` | `on_create_task_push_notification_config` | as returned |
| `GetTaskPushNotificationConfig` | `on_get_task_push_notification_config` | as returned |
| `ListTaskPushNotificationConfigs` | `on_list_task_push_notification_configs` | as returned |
| `GetExtendedAgentCard` | `on_get_extended_agent_card` | as returned |
| `DeleteTaskPushNotificationConfig` | `on_delete_task_push_notification_config` | `google.protobuf.Empty()` |

`mount_a2a_grpc` raises `ValueError("Authenticated A2A gRPC requires an identity source")` when `require_auth` is set without a source, then calls `app.add_route` eleven times.

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585, 604, and 695 types, `msgspec.Struct(frozen=True, gc=False)` for `CallMetadata`.

## Edge Cases & Error Semantics

Every row of chapter spec section 2.7 that names metadata, tenant, or task ownership applies here. In addition:

| Case | Behavior |
| --- | --- |
| `GrpcError` raised by `load_context` inside a stream producer | Propagates unchanged to the route helper; status 16 |
| `A2AError` raised after stream events were sent | Trailers carry the mapped status and details |
| `InvalidParamsError` with `data["errors"]` | Details include `BadRequest` field violations |
| Unmapped `A2AError` subclass | Status 2, message `"Unknown error type: ..."`, no details, as the SDK does |
| Telemetry | Spans come from `A2ARequestHandler._observe_rpc`; `traceparent` reaches it through state headers |

## Public-Seam Test Blueprint

Add to `src/py/tests/unit/agent/test_a2a_grpc_binding.py`. Tests mount onto a real `App`, look up the route handler, call it with `Request.from_parts`, and capture frames with `_set_stream_sink`. The service is a real `A2AService`.

| Test | Asserts |
| --- | --- |
| `test_mount_registers_every_service_method` | Eleven `POST` routes whose paths equal the SDK's `a2a_pb2_grpc` method names |
| `test_call_metadata_matches_grpcio_builder_rules` | Duplicate key gives `""`; two versions give `""`; extensions collected |
| `test_native_send_message_and_get_task_share_identity_scope` | Alice sends and reads; Bob gets status 5; no identity gets status 16; version `1.1` gets status 9 |
| `test_native_error_carries_error_info_details` | `grpc-status-details-bin` parses to `Status` with `ErrorInfo.domain == "a2a-protocol.org"` |
| `test_native_streaming_message_emits_task_then_completion` | First frame is `task`, last is a completed `status_update`, trailers OK |
| `test_native_subscribe_follows_task_to_completion` | Snapshot, then completion after the executor is released, then OK trailers |
| `test_native_push_config_methods_round_trip` | Create, get, list, delete; delete returns an empty message |
| `test_native_extended_card_requires_capability` | Status 9 when no extended card is configured |
| `test_native_rpc_spans_join_caller_trace` | `a2a.rpc.SendMessage` span has the caller's trace id and parent |

The existing grpcio test stays and keeps passing.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_grpc_binding.py -q
uv run --no-sync ruff check src/py/vertebra/agent/a2a
uv run --no-sync mypy src/py/vertebra/agent/a2a/grpc_routes.py src/py/vertebra/agent/a2a/grpc.py
```

## Acceptance Criteria

- All nine new tests and the existing grpcio test pass.
- `python -X importtime -c "import vertebra.agent.a2a.grpc_routes"` shows no `grpc` module in the import list.
- Measurement: a script times 5,000 `SendMessage` calls through the native handler with a no-op stream sink, and reports time spent outside `A2ARequestHandler.on_message_send`. Record the overhead per call in Notes. The end-to-end before and after numbers are recorded in t07.

## Notes & Discoveries

Done. `src/py/vertebra/agent/a2a/grpc_routes.py` exports `mount_a2a_grpc`, `call_metadata`, `CallMetadata`, `call_context`, and `resolve_caller`. `grpc.py`'s `_ContextBuilder.build` now calls `call_metadata`, `resolve_caller`, and `call_context`, so both bindings share metadata, identity, and context rules.

- `call_context` builds the `ServerCallContext` with `model_construct` (no pydantic validation per call) and takes the decoded request's `tenant`.
- `google.rpc` has no type stubs and `pyproject.toml` (ch07) has no override for it, so `status_pb2` and `error_details_pb2` load through `importlib.import_module`.
- Peer accessor: `request.asgi_scope()["client"]`, read only inside `load_context` when an identity source is set. ch04 left `request.asgi_scope()` in `routes.py` as well.
- Streaming routes poll for client close every 0.5 s, so a cancelled `SubscribeToTask` is released within the one-second sweep plus one poll.
- `python -X importtime -c "import vertebra.agent.a2a.grpc_routes"` still lists `grpc`: `sdk.py` imports `a2a.server.request_handlers`, whose package `__init__` imports `grpc_handler` (and `grpc`) whenever grpcio is installed. `grpc_routes.py` itself imports no `grpc` module.

Verification: `pytest test_a2a_grpc_binding.py` (13 pass: the grpcio test plus all nine blueprint tests, with `call_metadata` parametrized), ruff, mypy, pyright clean.

Measured (debug extension, Python no-op stream sink, load average 4.5–8): 5,000 real `SendMessage` calls 233 µs per call with 200 µs inside `on_message_send`; the 33 µs outside includes the service's background tasks that run between calls. With a stub `on_message_send` that resolves the context and returns a fixed task, the native layer costs 23.9 µs per call, of which `reply` with the test sink is the largest part (profile: `reply`, endpoint frame, `decode_grpc_frames`, `model_construct`, `Headers.items`).


[^chapter-spec]: [Chapter spec](../spec.md).
