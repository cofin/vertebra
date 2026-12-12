---
type: Task
id: "ch04:t21"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Synchronous AsgiSend, delete Python ASGI stream queue wrappers, and delete WsgiAdapter._run_callable"
description: "Convert AsgiSend.__call__ to synchronous EmptyAwaitable return, delete pure-Python AsgiStreamReceive/AsgiStreamSend/AsgiStreamQueuePair wrappers in favor of direct native AsgiStreamChannel, and delete pure-Python WsgiAdapter._run_callable."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t19"
  - "ch04:t20"
  - "ch04:t22"
read_set:
  - "src/py/vertebra/server/_asgi/_queues.py:90-200"
  - "src/py/vertebra/server/_asgi/_queues.py:520-702"
  - "src/py/vertebra/server/_asgi/__init__.py:1-75"
  - "src/py/vertebra/server/_asgi/_runner.py:495-555"
  - "src/py/vertebra/server/_wsgi/_adapter.py:100-251"
  - "src/py/vertebra/server/_mount_pipeline.py:10-25"
  - "src/py/vertebra/server/_mount_pipeline.py:170-225"
  - "src/py/tests/unit/server/test_asgi.py:980-1060"
  - "src/py/tests/unit/server/test_realtime_backpressure.py:1-85"
  - "src/py/tests/unit/server/test_wsgi.py:1-140"
files:
  - src/py/vertebra/server/_asgi/_queues.py
  - src/py/vertebra/server/_asgi/__init__.py
  - src/py/vertebra/server/_asgi/_runner.py
  - src/py/vertebra/server/_wsgi/_adapter.py
  - src/py/vertebra/server/_mount_pipeline.py
tests:
  - src/py/tests/unit/server/test_asgi.py
  - src/py/tests/unit/server/test_asgi_sse.py
  - src/py/tests/unit/server/test_realtime_backpressure.py
  - src/py/tests/unit/server/test_wsgi.py
estimated_loc: 215
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: asgi-queues
    resource: "repo:src/py/vertebra/server/_asgi/_queues.py::AsgiSend"
    title: "ASGI send/receive queue callables"
  - id: wsgi-adapter
    resource: "repo:src/py/vertebra/server/_wsgi/_adapter.py::WsgiAdapter"
    title: "WSGI adapter callable execution"
tags:
  - asgi
  - wsgi
  - performance
---

# ch04:t21 — Synchronous `AsgiSend`, Delete Python ASGI Stream Queue Wrappers, and Delete `WsgiAdapter._run_callable`

## Objective & Scope Boundary

Convert `AsgiSend.__call__` from `async def` to synchronous `def __call__(self, message)` returning `_EMPTY_SEND_AWAITABLE`, delete the pure-Python `AsgiStreamReceive`, `AsgiStreamSend`, and `AsgiStreamQueuePair` classes (eliminating pass-through wrapper indirection and switching `AsgiRunner`, `_mount_pipeline.py`, and `test_realtime_backpressure.py` directly onto native Rust `AsgiStreamChannel` and `encode_sse_message` from `ch04:t20`), and delete pure-Python `WsgiAdapter._run_callable` (`src/py/vertebra/server/_wsgi/_adapter.py:154-251`), routing `WsgiAdapter.run_environ` directly to Rust `run_wsgi_callable`[^asgi-queues][^wsgi-adapter].

## Bounded Read Manifest

- `src/py/vertebra/server/_asgi/_queues.py:90-200` and `520-702` — `AsgiStreamReceive`, `AsgiSend.__call__`, `AsgiStreamSend`, `AsgiStreamQueuePair`, and `_encode_sse_message`.
- `src/py/vertebra/server/_asgi/__init__.py:1-75` — ASGI package exports.
- `src/py/vertebra/server/_asgi/_runner.py:495-555` — `create_stream_queues` and `run_stream_session`.
- `src/py/vertebra/server/_wsgi/_adapter.py:100-251` — `handle_request`, `run_environ`, and pure-Python `_run_callable`.
- `src/py/vertebra/server/_mount_pipeline.py:10-25` and `170-225` — `AsgiStreamQueuePair` references to swap cleanly onto `AsgiStreamChannel` ahead of `ch04:t23`.
- `src/py/tests/unit/server/test_asgi.py:980-1060` — ASGI send/receive/trailers tests.
- `src/py/tests/unit/server/test_realtime_backpressure.py:1-85` — `AsgiStreamQueuePair` watermark backpressure tests.
- `src/py/tests/unit/server/test_wsgi.py:1-140` — WSGI adapter and `run_environ` tests.

## Contracts & Edge Cases

- **Direct synchronous `AsgiSend.__call__` (`_asgi/_queues.py`)**:
  - Change `async def __call__(self, message: dict[str, Any]) -> None:` to `def __call__(self, message: dict[str, Any]) -> EmptyAwaitable:`.
  - Process `http.response.start`, `http.response.body`, `http.response.pathsend`, `http.response.zerocopysend`, `http.response.trailers`, and `http.response.sse` synchronously (none of them await anything) and return `_EMPTY_SEND_AWAITABLE` (`EmptyAwaitable()`), eliminating coroutine object allocation on every ASGI `await send(...)` call.
  - Because `EmptyAwaitable` implements `__await__`, `await send(msg)` in ASGI applications requires no caller changes; protocol violations (`AsgiProtocolError`, `ConnectionResetError`) raise immediately on `send(msg)`.
- **Eliminate pass-through Python ASGI stream queue wrappers (`_asgi/_queues.py`, `_asgi/__init__.py`, `_asgi/_runner.py`, `_mount_pipeline.py`)**:
  - Delete pure-Python `AsgiStreamReceive`, `AsgiStreamSend`, and `AsgiStreamQueuePair` classes from `_asgi/_queues.py` and remove them from `__all__` in `src/py/vertebra/server/_asgi/_queues.py` and `src/py/vertebra/server/_asgi/__init__.py` (zero `X = Y` compatibility aliases per `PY-07`).
  - Delegate `_encode_sse_message` directly to `vertebra._vertebra.encode_sse_message`.
  - Update `AsgiRunner.create_stream_queues(...) -> AsgiStreamChannel` to instantiate and return `vertebra._vertebra.AsgiStreamChannel(maxsize, high_watermark=high_watermark, low_watermark=low_watermark)` directly, and simplify `AsgiRunner.run_stream_session(self, scope_or_request, channel: AsgiStreamChannel) -> None` to drive `await self._app(scope_arg, channel.receive, channel.send)` directly (deleting the dead `AsgiStreamReceive`/`AsgiStreamSend` branch).
  - Update `_mount_pipeline.py`'s `AsgiStreamQueuePair` call sites (lines 15, 172, 218, 748, 819, 1042) to construct `AsgiStreamChannel()` and call `pair.close_inbound()` instead of `pair.receive_queue.put_nowait(...)`, keeping `_mount_pipeline.py` green until `ch04:t23` deletes the remaining WSGI/RSGI shims.
  - Update `src/py/tests/unit/server/test_realtime_backpressure.py` to test `AsgiStreamChannel` directly (`channel.maxsize == 256`, `channel.is_send_paused`, `while channel.outbound_size > 0:`).
- **Delete `WsgiAdapter._run_callable` (`_wsgi/_adapter.py`)**:
  - Delete `WsgiAdapter._run_callable` (`lines 154-251`) and unused `WsgiFileWrapper` import if no longer referenced in `_adapter.py`.
  - Route `WsgiAdapter.run_environ(self, environ: WsgiEnviron, request_id: int = 0) -> Response` through `run_wsgi_callable(self._app, environ, request_id)`, translating `RuntimeError` into `WsgiError(str(exc)) from exc` identically to `handle_request`.
- **Edge cases**:
  - `inspect.isawaitable(send(msg))` is `True` for `AsgiSend.__call__` returning `_EMPTY_SEND_AWAITABLE`.
  - WSGI PEP 3333 violations (`start_response` called twice without `exc_info`, body yielded before `start_response`, invalid status code, `WsgiFileWrapper`) continue raising `WsgiError` or returning file/buffered `Response` via `run_wsgi_callable`.
  - Zero inline `#` comments in Python; use PEP 585/604 types.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Direct `AsgiSend` awaitable without coroutine allocation | `test_asgi.py` | `await send(...)` completes with zero coroutine allocation (`type(send(msg)) is EmptyAwaitable`) and raises `AsgiProtocolError` on protocol violations. |
| Direct native `AsgiStreamChannel` watermarks, streaming, & SSE | `test_asgi.py`, `test_asgi_sse.py`, `test_realtime_backpressure.py` | Default `maxsize == 256`, high/low watermark pause/resume, `AsgiRunner.run_stream_session`, trailers, and SSE framing pass cleanly with zero Python queue wrappers. |
| `WsgiAdapter.run_environ` via Rust `run_wsgi_callable` | `test_wsgi.py` | Normal responses, `write()` callback, `WsgiFileWrapper`, `exc_info`, and PEP 3333 `WsgiError` violations pass; `WsgiAdapter` has no `_run_callable` method. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_asgi_sse.py src/py/tests/unit/server/test_realtime_backpressure.py src/py/tests/unit/server/test_wsgi.py src/py/tests/unit/server/test_mount_pipeline.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server/_asgi/_queues.py src/py/vertebra/server/_asgi/__init__.py src/py/vertebra/server/_asgi/_runner.py src/py/vertebra/server/_wsgi/_adapter.py src/py/vertebra/server/_mount_pipeline.py src/py/tests/unit/server/test_realtime_backpressure.py
uv run --no-sync mypy src/py/vertebra/server/_asgi/_queues.py src/py/vertebra/server/_asgi/__init__.py src/py/vertebra/server/_asgi/_runner.py src/py/vertebra/server/_wsgi/_adapter.py src/py/vertebra/server/_mount_pipeline.py
```

## Acceptance Criteria

- [ ] `AsgiSend.__call__` is synchronous and returns `_EMPTY_SEND_AWAITABLE`.
- [ ] Pure-Python `AsgiStreamReceive`, `AsgiStreamSend`, and `AsgiStreamQueuePair` classes are deleted; `AsgiRunner`, `_mount_pipeline.py`, and `test_realtime_backpressure.py` use native Rust `AsgiStreamChannel` and `encode_sse_message` directly.
- [ ] `WsgiAdapter._run_callable` is deleted and `run_environ` delegates to Rust `run_wsgi_callable`.
- [ ] All ASGI, SSE, realtime backpressure, mount pipeline, and WSGI tests, Ruff, and Mypy pass cleanly.
