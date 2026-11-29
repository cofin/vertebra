---
type: Task
id: "native-hot-paths:ch04:t08"
chapter_id: ch04-a2a-request-path
title: Model operations and single-owner streams
description: Give A2ARequestHandler transport-neutral model operations shared by JSON and gRPC, replace _observe_stream with a stream that owns its span, and serialize push events without protobuf.
status: draft
state: completed
priority: high
verification_strategy: handler-operation-tests-plus-grpc-regression
worksheet_format: full
depends_on: ["native-hot-paths:ch04:t03", "native-hot-paths:ch04:t07"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/wire.py
  - src/py/vertebra/agent/a2a/grpc.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/telemetry.py
  - src/py/tests/unit/agent/test_a2a_sdk.py
  - src/py/tests/unit/agent/test_a2a_grpc_binding.py
files:
  - src/py/vertebra/agent/a2a/sdk.py
tests:
  - src/py/tests/unit/agent/test_a2a_sdk.py
estimated_loc: 300
plan_revision: 1
plan_commit: null
commit: 60b84ac5
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec section 2.6
tags: [a2a, protobuf, streams, telemetry]
---
# Model operations and single-owner streams

## Objective & Scope Boundary

Implement chapter spec section 2.6 in `agent/a2a/sdk.py`. [^chapter-spec] Covers brief item 8 and the handler halves of items 2 and 4. Edit only `sdk.py`. `routes.py` keeps calling the `on_*` methods until t10, so they stay behavior-compatible. `grpc.py` is unchanged; ch12 relies on `on_message_send_stream` and `on_subscribe_to_task`.

## Bounded Read Manifest

Read `sdk.py` and `wire.py` in full. In `grpc.py` read `_ContextBuilder.build`. In `service.py` read `send_message`, `respond_direct`, `send_streaming_message`, `subscribe_to_task`, and the push config methods. In `agent/telemetry.py` read `span_rpc` and `_span` to confirm the span is a `contextmanager` that sets `TraceContext` and may activate an SDK span.

## Symbol & Signature Contracts

`A2ACall`, `A2AEventStream`, and the operation signatures are in chapter spec section 2.6. Additional private pieces:

```python
def _call_from_server_context(context: ServerCallContext) -> A2ACall: ...

class A2ARequestHandler(RequestHandler):
    async def _authorize(self, call: A2ACall, field_tenant: str) -> tuple[AgentContext, str]: ...
    def _accept(self, message: models.Message, options: models.A2ASendOptions) -> None: ...
```

- `_authorize` holds the version check, the required-extension check, context loading through `call.load_context`, and tenant selection and authorization, moved from `_context`. It does not call `validate_proto_required_fields`.
- `_accept` holds the input-mode check and the push capability check from `_incoming`, reading `part.media_type` from the model. It raises `InvalidParamsError("A2A send requires a user message with at least one part")` for a non-user role or empty parts.
- Each `on_*` method does four steps: `validate_proto_required_fields(params)`, convert with the existing `_*_from_wire` helpers, call the model operation with `_call_from_server_context(context)` and the request's `tenant` field, and convert the result with the existing `_*_to_wire` helpers.
- `_call_from_server_context` reads `headers`, `AGENT_CONTEXT`, `AGENT_CONTEXT_LOADER`, and `TRANSPORT` from `context.state`, plus `tenant` and `requested_extensions`.
- `serialize_push_event(event)` returns `(wire.encode_stream_event(event), "application/a2a+json")`. On `WireShapeError` it uses the previous protobuf expression.
- Delete `_observe_stream`, `_message_send_stream`, `_subscribe_to_task`, `_context`, and `_incoming`.

`A2AEventStream`:

- Constructed by `open_send_stream` and `open_task_stream`, which are awaited in the request task.
- `open_*` creates `ctx = contextvars.copy_context()` and runs one setup coroutine with `asyncio.get_running_loop().create_task(setup(), context=ctx)`, then awaits it.
- Setup enters `self._observe_rpc(operation, call)` with `__enter__`, runs `_authorize`, the capability check, `_accept`, and `respond_direct`, then opens the service generator and awaits its first event.
- Setup failure exits the span inside the same task with the exception and re-raises to the caller of `open_*`.
- `__anext__` returns the buffered first event once, then `await anext(self._source)` under the service error mapping. It runs in whichever task consumes the stream.
- `aclose` is idempotent. It closes the service generator, then exits the span with `ctx.run(span.__exit__, exc_type, exc, tb)`, passing the stream's failure when there was one.
- A direct responder reply makes a one-event stream holding the `models.Message`.
- `on_message_send_stream` and `on_subscribe_to_task` stay async generators: open the stream, yield `_event_to_wire(event)` or `_message_to_wire(message)` per event, and `aclose` in `finally`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Unsupported `A2A-Version` | `VersionNotSupportedError` before any work |
| Required extension not requested | `ExtensionSupportRequiredError` with `requiredExtensions` |
| Tenant in the path and in the body differ | `InvalidParamsError("Conflicting tenant selectors")` |
| Streaming disabled | `UnsupportedOperationError` raised from `open_*`, before any event |
| Service raises `JSONRPCException` | Mapped through `_ERRORS`, as `_service_errors` does today |
| Consumer task changes between events | No error; the span exits in its own `Context` |
| Consumer never calls `aclose` | Not supported. Every caller closes in `finally`: the `on_*` generators here and `_PrimedStream` in `routes.py` |
| `aclose` during a pending `__anext__` | The pending call ends with `StopAsyncIteration` or the cancellation that interrupted it |

## Public-Seam Test Blueprint

Add to `test_a2a_sdk.py`:

- `test_model_send_and_proto_send_return_the_same_task`: `send` and `on_message_send` on equal input give equal results after conversion.
- `test_stream_span_covers_the_stream_and_parents_the_task_span`: with a recording telemetry recorder, the RPC span ends at `aclose`, and the `a2a` task span has it as parent.
- `test_stream_can_be_consumed_from_a_different_task`: first event read in one task, the rest and `aclose` in another, with no error and one finished span.
- `test_open_stream_fails_before_any_event_when_streaming_is_disabled`
- `test_no_producer_task_or_memory_stream_per_stream`: `asyncio.all_tasks()` during iteration holds the consumer and the executor job only.
- `test_push_event_bytes_equal_the_protobuf_form`: `serialize_push_event` output equals the protobuf expression as decoded JSON.

Keep every existing test in `test_a2a_sdk.py` and `test_a2a_grpc_binding.py` green without edits to their assertions.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/sdk.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/sdk.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_sdk.py src/py/tests/unit/agent/test_a2a_grpc_binding.py src/py/tests/unit/agent/test_a2a_http_bindings.py -q
```

## Acceptance Criteria

- The new tests pass; the SDK, gRPC, and HTTP binding suites pass.
- `git grep -nE "_observe_stream|create_memory_object_stream" src/py/vertebra/agent/a2a/sdk.py` returns nothing.
- `validate_proto_required_fields` is called only inside `on_*` methods.
- Measurement, recorded here before and after: stream a task that emits 1,000 artifact events through `on_message_send_stream` and time per-event delivery to the consumer. The after value is at least 3× lower.
- Measurement: tasks alive per open stream, from `len(asyncio.all_tasks())` with 100 idle streams. Before is 100 producer tasks; after is zero.

## Notes & Discoveries

OpenTelemetry check: with the OTel SDK installed (`AgentTelemetryRecorder(tracer_provider=TracerProvider())`, in-memory exporter), a stream read first in one task and finished and closed in another exports `a2a.rpc.SendStreamingMessage` plus the task spans, and the root logger records no detach error. `activate_span` (`trace.use_span`) exits cleanly through `Context.run`.

Done:

- `A2ACall`, `A2AEventStream`, and the eleven model operations are in `sdk.py`; `_call_from_server_context` builds the call from `ServerCallContext.state`. `_authorize` and `_accept` replace `_context` and `_incoming`; `_observe_stream`, `_message_send_stream`, and `_subscribe_to_task` are deleted. Every `on_*` method validates with `validate_proto_required_fields`, converts with the existing helpers, and calls the model operation (11 call sites, none elsewhere).
- `_open_stream` runs setup in a task created with `context=contextvars.copy_context()`, enters the span there, and exits it there on a setup failure. `A2AEventStream.aclose` closes the service generator and exits the span with `Context.run`; a stream closed before it finished passes `GeneratorExit`, so the span records status 499 as the old producer cancellation did (`test_native_primed_stream_closes_if_client_disconnects_before_first_frame` stays green).
- `serialize_push_event` uses `wire.encode_stream_event` and falls back to the protobuf expression on `WireShapeError`.

Deviations:

- `_message_from_wire` keeps its user-role and non-empty-parts check, so the protobuf path still rejects at conversion and the t03 decode-equality oracle is unchanged; `_accept` repeats the check for model callers.
- Validation and conversion in `on_*` now run before the span and before the version check, as the four-step order in Symbol & Signature Contracts states. A request that is both malformed and of an unsupported version now reports the malformed field.
- `_authorize` no longer writes a loaded `AgentContext` back into `ServerCallContext.state`; each operation loads it once.

Verification: ruff, ruff format, mypy, pyright pass on `sdk.py`; SDK, gRPC, and HTTP binding suites pass (28 tests); the wire suite passes. `git grep -nE "_observe_stream|create_memory_object_stream" src/py/vertebra/agent/a2a/sdk.py` returns nothing.

Measurements (`t08_bench.py` scratch script, load average 11 before, 35 after):

| Measurement | Before | After |
| --- | --- | --- |
| Per-event delivery through `on_message_send_stream`, 1,000 artifact events, best of 5 | 42.11 µs | 4.39 µs (9.6×) |
| Tasks alive with 100 idle streams | 200 (100 producers, 100 executor jobs) | 100 (executor jobs only) |

[^chapter-spec]: [Chapter spec](../spec.md), section 2.6.
