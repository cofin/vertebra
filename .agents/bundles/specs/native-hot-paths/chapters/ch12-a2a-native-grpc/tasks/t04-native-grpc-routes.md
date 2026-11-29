---
type: Task
id: native-hot-paths:ch12:t04
chapter_id: ch12-a2a-native-grpc
title: Add native gRPC route helpers
description: Add grpc_unary_route and grpc_stream_route, which decode one protobuf request, drive GrpcResponseStream, map errors to trailers, enforce grpc-timeout, and stop on client close.
status: draft
state: completed
priority: high
verification_strategy: stream-sink-unit-tests
worksheet_format: full
depends_on: ["native-hot-paths:ch12:t02", "native-hot-paths:ch12:t03"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
  - .agents/bundles/knowledge/domains/extensions/grpc.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - src/py/vertebra/extensions/grpc/__init__.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/_vertebra.pyi
  - src/py/tests/unit/extensions/test_grpc_service.py
files:
  - src/py/vertebra/extensions/grpc/routes.py
  - src/py/vertebra/extensions/grpc/__init__.py
  - src/py/vertebra/server/_dispatch.py
tests:
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/server/test_runner.py
estimated_loc: 260
plan_revision: 1
plan_commit: null
commit: 9ca1c7e4
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
    title: Chapter spec sections 2.4, 2.6, and 2.7
tags: [grpc, native-routes, python-framework, deadlines]
---
# Add native gRPC route helpers

## Objective & Scope Boundary

Give any service a way to serve unary and server-streaming gRPC from native routes. The helpers own call lifecycle. Callers supply a protobuf request class and a coroutine or async iterator that returns serialized bytes. This task does not register A2A methods and does not change `GrpcServiceRegistry.handle_asgi` or the procedure gRPC route. Contracts are fixed in the chapter spec. [^chapter-spec]

## Bounded Read Manifest

- `extensions/grpc/__init__.py` — `GrpcStatus`, `GrpcError`, `__all__`.
- `_dispatch.py` — `_dispatch_special_return`, `_try_submit_native_special_return`, and the two call sites that test `isinstance(raw, vr_cls)` first.
- `_app.py` — `Route` construction in `_register_procedure_and_mount` for a `POST` path that contains dots.
- `_vertebra.pyi` — `Request.decode_grpc`, `Request.headers`, `Request.request_id`, `GrpcResponseStream`.

## Symbol & Signature Contracts

Signatures of `grpc_unary_route`, `grpc_stream_route`, `GrpcUnaryCall`, and `GrpcStreamCall` are fixed in chapter spec section 2.4. `routes.py` exports those four names.

Each helper returns `Route(method="POST", path=path, handler=endpoint, tags=("grpc",))`. The generated `endpoint(request)` does this, in order:

1. Yield once with `await asyncio.sleep(0)` when `asyncio.current_task()` is `None`, so timeouts and context variables have a task.
2. Create `GrpcResponseStream(request.request_id, "application/grpc+proto", max_message_bytes)`.
3. Read `grpc-timeout` with `request.headers.get`. When present, convert with `grpc_timeout_seconds` and run the rest under `asyncio.timeout`.
4. Decode with `request.decode_grpc_frames(request_type, "proto")` and require exactly one message. Anything else finishes with status 3.
5. Unary: `payload = await call(message, request)`, then `stream.reply(payload)`.
6. Streaming: iterate `call(message, request)` and `stream.send(item)` per item, then `stream.finish()`. The iterator is closed with `aclosing`.
7. Return the stream object.

Streaming installs one `loop.call_later(close_poll_seconds, ...)` timer after the first `send`. The callback checks `stream.closed`, cancels the endpoint task when true, and re-arms otherwise. The timer is cancelled in `finally`.

`GrpcError.__init__` becomes `(self, status: GrpcStatus, details: str = "", *, status_details: bytes | None = None)`. The endpoint maps `GrpcError` to `stream.finish(status, details, status_details)`.

In `_dispatch.py`, `_dispatch_special_return` begins with `if type(raw) is GrpcResponseStream:`. When the stream is not finished it calls `raw.finish(13, "handler returned an unfinished stream")`. It returns `True` and submits nothing else. `GrpcResponseStream` is imported from `vertebra._vertebra` beside `submit_stream_frame`.

Repository rules for this code: no inline `#` comments, Google-style docstrings, PEP 585, 604, and 695 types.

## Edge Cases & Error Semantics

| Case | Trailers |
| --- | --- |
| `GrpcError(status, details)` from `call` | `status`, `details`, and `status_details` when set |
| `TimeoutError` from the deadline scope | 4, `"deadline exceeded"` |
| Malformed `grpc-timeout` | Not reachable; `response.rs` rejects it before dispatch |
| `ValueError` from `send` or `reply` over the size limit | 8 |
| `ConnectionResetError` from `send` | None; iterator closed; stream returned as is |
| `asyncio.CancelledError` from the close timer | None; iterator closed; error is swallowed because the peer is gone |
| `asyncio.CancelledError` from worker shutdown | `finish(14, "server shutting down")`, then re-raise |
| Any other exception | 2, message is `type(exc).__name__`; the exception is logged with `log.exception` |
| Request body with no frame | 3 |

The close timer sets a flag before it cancels the task, so the endpoint can tell peer close from shutdown.

## Public-Seam Test Blueprint

Add to `src/py/tests/unit/extensions/test_grpc_service.py`. Tests build a `Request.from_parts` with an LPM-framed protobuf body, install `_set_stream_sink`, and await the route handler.

| Test | Asserts |
| --- | --- |
| `test_grpc_unary_route_replies_with_ok_trailers` | Message frame decodes to the response; trailers carry `grpc-status: 0` |
| `test_grpc_unary_route_maps_grpc_error_with_details` | Status, percent-encoded message, and `grpc-status-details-bin` |
| `test_grpc_unary_route_reports_unknown_for_unexpected_error` | Status 2; message is the type name; exception text absent |
| `test_grpc_unary_route_enforces_grpc_timeout` | `grpc-timeout: 50m` with a slow call gives status 4 |
| `test_grpc_unary_route_rejects_undecodable_request` | Status 3 |
| `test_grpc_stream_route_sends_each_item_then_ok` | One headers frame, N message frames, OK trailers |
| `test_grpc_stream_route_error_after_items_sets_trailers` | Items delivered, then mapped status |
| `test_grpc_stream_route_stops_when_peer_closes` | Sink returns `False`; the source iterator's `finally` runs; no trailers frame |
| `test_grpc_stream_route_polls_close_while_idle` | Idle iterator with `close_poll_seconds=0.01` and a closing sink is cancelled |

Add to `src/py/tests/unit/server/test_runner.py`:

| Test | Asserts |
| --- | --- |
| `test_dispatch_treats_grpc_response_stream_as_submitted` | No unary response is submitted for a finished stream |
| `test_dispatch_finishes_unfinished_grpc_response_stream` | Trailers with status 13 are emitted |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_grpc_service.py src/py/tests/unit/server/test_runner.py -q
uv run --no-sync ruff check src/py/vertebra/extensions/grpc src/py/vertebra/server/_dispatch.py
uv run --no-sync mypy src/py/vertebra/extensions/grpc src/py/vertebra/server/_dispatch.py
```

These need the extension built by t02 and t03 (`make dev-ext EXT=core`).

## Acceptance Criteria

- All eleven tests pass.
- Measurement: with a no-op stream sink, time 50,000 unary calls through a `grpc_unary_route` handler and through `GrpcServiceRegistry.handle_asgi` for the same protobuf echo method. Record both in Notes. The native route must be faster.
- A route that returns anything other than `GrpcResponseStream` pays one extra `type(raw) is` check on the special-return path and nothing on the `vr_cls` fast path.
- `routes.py` does not import `grpc` (grpcio).

## Notes & Discoveries

Done. `src/py/vertebra/extensions/grpc/routes.py` exports `grpc_unary_route`, `grpc_stream_route`, `GrpcUnaryCall`, and `GrpcStreamCall`; `GrpcError` takes `status_details`; `_dispatch_special_return` starts with the `type(raw) is GrpcResponseStream` branch.

- Both endpoints yield once when no task is running (step 1). Skipping the yield for unary calls without `grpc-timeout` left A2A handlers that await thread offloads without a task.
- Decoding uses `Request.decode_grpc_frames(request_type, "proto")` and requires exactly one message. `decode_grpc` accepts an empty or unframed body as one raw payload, so a request with no frame decoded to a default message instead of status `3`.
- Deadlines use a `asyncio.timeout` scope and `scope.expired()`, so a `TimeoutError` raised by the call itself maps to status `2`, not `4`.
- The close timer sets `peer_closed` before cancelling; the endpoint then calls `task.uncancel()` and returns without trailers.

Verification: `pytest test_grpc_service.py test_runner.py` (all pass; 12 new route tests and 4 dispatch tests including the Rust native return path), ruff, mypy, and pyright clean on `extensions/grpc` and `_dispatch.py`. `routes.py` imports no `grpc` module. Live: `test_native_route_unary_and_error_trailers` and `test_native_route_stream_ends_with_ok_trailers` pass against vertebra-server over h2c in both topologies.

Measured (`scratchpad/ch12/t04_bench2.py`, protobuf `StringValue` echo, 50,000 calls, best of 5, load average 7–14). The native no-op sink is the existing test-only `_sse_capture(True, record=False)` in `vertebra-py/src/sse.rs`, which installs a Rust stream sink that accepts and drops each frame; a captured run confirms one message frame and one trailers frame per call.

| Build | Sink | `grpc_unary_route` | `GrpcServiceRegistry.handle_asgi` |
| --- | --- | --- | --- |
| Release | Native no-op | 1.31 µs | 4.87 µs |
| Release | Python no-op (`_set_stream_sink`) | 1.75 µs | 4.86 µs |
| Debug | Native no-op | 9.10 µs | 4.79 µs |
| Debug | Python no-op | 12.12 µs | 4.79 µs |

The native route is 3.7 times faster than `handle_asgi` on the release build. The earlier 12.1 µs reading came from the debug build: the route's Rust frame encoding and GIL hand-offs run unoptimized there, while the ASGI path is pure Python and costs the same in both builds. The Python sink adds about 0.45 µs per call (two callbacks that re-attach the GIL and build header lists).

- Remaining: none. The route helpers are in `9ca1c7e4`.

[^chapter-spec]: [Chapter spec](../spec.md).
