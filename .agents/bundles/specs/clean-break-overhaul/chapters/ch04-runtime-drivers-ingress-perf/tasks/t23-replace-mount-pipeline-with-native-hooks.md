---
type: Task
id: "ch04:t23"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Replace pure-Python _mount_pipeline.py shims with native Rust mount hooks"
description: "Rewrite src/py/vertebra/server/_mount_pipeline.py onto native Rust AsgiStreamChannel, WsgiMountCapture, and RsgiMountProtocol hooks, deleting pure-Python protocol shims while keeping MiddlewareMountRunner and wrap_mount_runners intact."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t19"
  - "ch04:t21"
  - "ch04:t22"
read_set:
  - "src/py/vertebra/_vertebra.pyi:180-320"
  - "src/py/vertebra/server/_mount_pipeline.py:40-365"
  - "src/py/vertebra/server/_mount_pipeline.py:645-735"
  - "src/py/tests/unit/server/test_mount_pipeline.py:1-140"
  - "src/py/tests/unit/server/test_mount_pipeline_rsgi.py:1-140"
files:
  - src/py/vertebra/server/_mount_pipeline.py
tests:
  - src/py/tests/unit/server/test_mount_pipeline.py
  - src/py/tests/unit/server/test_mount_pipeline_rsgi.py
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: mount-pipeline
    resource: "repo:src/py/vertebra/server/_mount_pipeline.py::MiddlewareMountRunner"
    title: "Mounted protocol middleware runner"
tags:
  - mount-pipeline
  - pyo3
  - performance
---

# ch04:t23 — Replace Pure-Python `_mount_pipeline.py` Shims with Native Rust Mount Hooks

## Objective & Scope Boundary

Rewrite `src/py/vertebra/server/_mount_pipeline.py` to drive ASGI (`AsgiStreamChannel`), WSGI (`WsgiMountCapture`), and RSGI (`RsgiMountProtocol`) mounts through the native Rust hooks exported and verified in `ch04:t22`—deleting pure-Python `_RsgiHttpShim`, `_RsgiTransportShim`, `_RsgiEnd`, `_WsgiEnd`, `_WsgiCall`, and `_ClientGone` (~600+ LOC removed) while retaining `src/py/vertebra/server/_mount_pipeline.py` as a thin orchestrator preserving `MiddlewareMountRunner` and `wrap_mount_runners` public behavior (`worker.py`, `test_worker.py`, `ch06:t07`)[^mount-pipeline]. This task is pure Python and needs no Rust rebuild.

## Bounded Read Manifest

- `src/py/vertebra/_vertebra.pyi:180-320` — `AsgiStreamChannel`, `WsgiMountCapture`, `RsgiMountProtocol`, and `RsgiMountTransport` stub signatures exported in `ch04:t22`.
- `src/py/vertebra/server/_mount_pipeline.py:40-365` — `MiddlewareMountRunner`, `_asgi_endpoint`, `_wsgi_endpoint`, `_rsgi_endpoint`, `wrap_mount_runners`.
- `src/py/vertebra/server/_mount_pipeline.py:645-735` — `_StreamHolder` and `_TrackedStream`.
- `src/py/tests/unit/server/test_mount_pipeline.py:1-140` — ASGI and WSGI mount middleware pipeline tests.
- `src/py/tests/unit/server/test_mount_pipeline_rsgi.py:1-140` — RSGI mount middleware pipeline tests.

## Symbol & Signature Contracts

1. **`src/py/vertebra/server/_mount_pipeline.py` (thin orchestrator retained; pure-Python protocol shims deleted)**:
   - Preserve public API: `__all__ = ("MiddlewareMountRunner", "wrap_mount_runners")`, `MiddlewareMountRunner.spawn_batch`, `MiddlewareMountRunner.run_single`, `MiddlewareMountRunner.inner`, and `wrap_mount_runners`.
   - `_asgi_endpoint`: use `AsgiStreamChannel` directly with native `encode_sse_message` for `http.response.sse`, keeping eager task cancellation and `close_inbound()` cleanup on drop/error.
   - `_wsgi_endpoint`: instantiate `capture = WsgiMountCapture()`, run `loop.run_in_executor(get_worker_executor(), capture.run, adapter.app, environ)`, await `capture.next_event()`, and return unary `Response`, `Response.from_file`, or a thin async iterator over `capture.next_event()` calling `capture.cancel()` on close.
   - `_rsgi_endpoint`: instantiate `proto = RsgiMountProtocol(request.body or b"")`, run an eager task calling `target(scope, proto)` with `proto.signal_exit(...)` in `finally`, and await `proto.next_event()`. Return a unary `Response`, a file or file-range `Response`, or a thin async iterator over `proto.next_event()` that closes `proto` on middleware drop.
   - Delete pure-Python `_RsgiHttpShim`, `_RsgiTransportShim`, `_RsgiEnd`, `_WsgiEnd`, `_WsgiCall`, and `_ClientGone` (~600+ LOC of pure-Python protocol emulation removed).
   - Align `_serve` with `ch04:t19`'s native submission path (using `TestResponseSink` or buffered response capture for `run_single` so `spawn_batch` submits natively through `submit_batch_raw`/`submit_stream_frame`).
   - Follow Vertebra Python rules: PEP 585/604 types, Google docstrings, zero inline `#` comments.

## Edge Cases & Error Semantics

- **Middleware drops streaming response**: Root middleware may replace a mount's streaming placeholder with another response. `_StreamHolder.aclose_if_unconsumed()` still cancels the ASGI task, `WsgiMountCapture`, or `RsgiMountProtocol` stream so worker threads and tasks never leak.
- **Mount app raises before sending headers**: Exception propagates through root middleware's `ExceptionDispatchContext` cleanly for ASGI (`AsgiProtocolError` or app exception), WSGI (`WsgiError` or app exception), and RSGI (app exception or protocol error).
- **Buffered `run_single`**: Collects streaming bodies into a single `Response` accurately for ASGI, WSGI, and RSGI mounts.

## Public-Seam Test Blueprint

- Run the full existing `test_mount_pipeline.py`, `test_mount_pipeline_rsgi.py`, and `test_worker.py` suites covering unary, streaming, file/pathsend/file-range, trailers, SSE, middleware header mutation, middleware short-circuit drop, and error propagation across ASGI, WSGI, and RSGI mounts.
- Add assertion verifying pure-Python shim classes (`_RsgiHttpShim`, `_RsgiTransportShim`, `_WsgiCall`) are removed from `_mount_pipeline`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_mount_pipeline.py src/py/tests/unit/server/test_mount_pipeline_rsgi.py src/py/tests/unit/server/test_worker.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server/_mount_pipeline.py src/py/tests/unit/server/test_mount_pipeline.py src/py/tests/unit/server/test_mount_pipeline_rsgi.py
uv run --no-sync mypy src/py/vertebra/server/_mount_pipeline.py
```

## Acceptance Criteria

- [ ] `_mount_pipeline.py` runs ASGI, WSGI, and RSGI mounts over native Rust `AsgiStreamChannel`, `WsgiMountCapture`, and `RsgiMountProtocol` hooks with pure-Python `_RsgiHttpShim`/`_RsgiTransportShim`/`_WsgiCall` shims removed.
- [ ] `MiddlewareMountRunner` and `wrap_mount_runners` remain exported from `src/py/vertebra/server/_mount_pipeline.py`.
- [ ] `test_mount_pipeline.py`, `test_mount_pipeline_rsgi.py`, `test_worker.py`, Ruff, and Mypy pass with zero errors.

## Notes & Discoveries

- Verify `src/py/tests/unit/server/test_mount_pipeline.py` and `test_mount_pipeline_rsgi.py` do not directly import private deleted shim names; if any white-box test did, update it to assert via `MiddlewareMountRunner` public seams.
- Downstream coordination note: `src/py/vertebra/server/_mount_pipeline.py` is retained as a thin Python orchestrator (matching `ch06:t07` and `worker.py`), with only its pure-Python protocol shims deleted. When `ch08` curates OKF knowledge chapters (`mounted-vertebra-apps.md`, `worker-and-protocols.md`), describe `_mount_pipeline.py` as rewritten onto native Rust mount hooks rather than deleted.
