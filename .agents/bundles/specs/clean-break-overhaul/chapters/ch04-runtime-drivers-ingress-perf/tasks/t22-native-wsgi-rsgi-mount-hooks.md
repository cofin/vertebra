---
type: Task
id: "ch04:t22"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Native Rust WsgiMountCapture and RsgiMountProtocol hooks, exports, rebuild, and tests"
description: "Implement and export WsgiMountCapture and RsgiMountProtocol/RsgiMountTransport in vertebra-py and _vertebra.pyi, run the serialized make dev-ext EXT=core rebuild checkpoint, and verify all new vertebra-py bindings from Python."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t02"
  - "ch04:t04"
  - "ch04:t05"
  - "ch04:t06"
  - "ch04:t10"
  - "ch04:t12"
  - "ch04:t13"
  - "ch04:t15"
  - "ch04:t16"
  - "ch04:t17"
  - "ch04:t20"
  - "ch04:t25"
read_set:
  - "src/rs/vertebra-py/src/wsgi/runner.rs:140-230"
  - "src/rs/vertebra-py/src/wsgi/runner.rs:920-1040"
  - "src/rs/vertebra-py/src/rsgi/http.rs:125-275"
  - "src/rs/vertebra-py/src/rsgi/http.rs:590-660"
  - "src/rs/vertebra-py/src/lib.rs:1-140"
  - "src/py/vertebra/_vertebra.pyi:180-320"
  - "src/py/vertebra/server/_mount_pipeline.py:365-640"
  - "src/py/vertebra/server/_mount_pipeline.py:830-1040"
files:
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/py/tests/unit/server/test_mount_native_hooks.py
estimated_loc: 265
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: wsgi-runner-rs
    resource: "repo:src/rs/vertebra-py/src/wsgi/runner.rs::run_wsgi_callable"
    title: "Native Rust WSGI callable runner"
  - id: rsgi-http-rs
    resource: "repo:src/rs/vertebra-py/src/rsgi/http.rs::RsgiHttpProtocol"
    title: "Native Rust RSGI HTTP protocol and transport"
  - id: py-lib
    resource: "repo:src/rs/vertebra-py/src/lib.rs"
    title: "PyO3 _vertebra module exports"
  - id: mount-pipeline
    resource: "repo:src/py/vertebra/server/_mount_pipeline.py"
    title: "Mounted WSGI and RSGI middleware capture semantics"
tags:
  - wsgi
  - rsgi
  - pyo3
---

# ch04:t22 — Native Rust `WsgiMountCapture` and `RsgiMountProtocol` Hooks, Exports, Rebuild, and Tests

## Objective & Scope Boundary

Implement the native Rust mount-capture state machines (`WsgiMountCapture` in `src/rs/vertebra-py/src/wsgi/runner.rs` and `RsgiMountProtocol`/`RsgiMountTransport` in `src/rs/vertebra-py/src/rsgi/http.rs`) and export all three immediately in `src/rs/vertebra-py/src/lib.rs` with typed stubs in `src/py/vertebra/_vertebra.pyi`[^wsgi-runner-rs][^rsgi-http-rs][^py-lib][^mount-pipeline]. Run the serialized `make dev-ext EXT=core` rebuild checkpoint (covering `ch04:t05`, `t06`, `t12`, `t13`, `t14`, `t18`, `t20`, and `t22`), and exercise the newly exported classes directly from Python in `src/py/tests/unit/server/test_mount_native_hooks.py` alongside `t14`/`t18`/`t20`'s Python test suites. Do not edit `_mount_pipeline.py` or `test_rsgi_protocol.py` here (`ch04:t19` owns `test_rsgi_protocol.py` and `ch04:t23` rewrites `_mount_pipeline.py`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/wsgi/runner.rs:140-230` — `WsgiStartResponse` status/header validation and `write()` callback.
- `src/rs/vertebra-py/src/wsgi/runner.rs:920-1040` — `run_wsgi_callable` iterator and `WsgiFileWrapper` handling.
- `src/rs/vertebra-py/src/rsgi/http.rs:125-275` — `RsgiTransport` and `RsgiHttpProtocol` state.
- `src/rs/vertebra-py/src/rsgi/http.rs:590-660` — `RsgiHttpProtocol` Python methods (`response_empty`, `response_str`, `response_bytes`, `response_file`, `response_file_range`, `response_stream`).
- `src/rs/vertebra-py/src/lib.rs:1-140` — PyO3 module registration.
- `src/py/vertebra/_vertebra.pyi:180-320` — WSGI and RSGI stub declarations.
- `src/py/vertebra/server/_mount_pipeline.py:365-640` — exact `_RsgiHttpShim`/`_RsgiTransportShim` contract for mounted middleware capture.
- `src/py/vertebra/server/_mount_pipeline.py:830-1040` — exact `_WsgiCall` bounded-queue streaming contract.

## Contracts & Edge Cases

- **`WsgiMountCapture` (`src/rs/vertebra-py/src/wsgi/runner.rs`)**:
  - `#[pyclass(name = "WsgiMountCapture", frozen, immutable_type)] pub struct WsgiMountCapture` holding a bounded Rust `std::sync::Condvar`-backed ring (`capacity: usize`, default `64`) of `WsgiMountEvent::{Chunk(Bytes), Unary { status, headers, body }, File { status, headers, path }, End, Error(Py<PyAny>)}` plus `closed: AtomicBool`, `status: u16`, `headers: Vec<(String, String)>`, and an async wakeup hook (`loop_obj.call_soon_threadsafe`) for the event-loop consumer.
  - `run(&self, py: Python<'_>, app: &Bound<'_, PyAny>, environ: &Bound<'_, PyAny>) -> PyResult<()>`: executes the WSGI callable on the worker executor thread reusing `WsgiStartResponse` validation (status `100..=599`, duplicate `start_response` check, `exc_info`, `WsgiFileWrapper` fast path, `result_iter.close()` in `finally`). If the response finishes in one body chunk or `WsgiFileWrapper`, emits `Unary` or `File` directly; otherwise streams chunks with backpressure until closed or complete.
  - `next_event(&self, py: Python<'_>) -> PyResult<Py<PyAny>>`: async-compatible awaitable returning `(kind_tag, payload)` on the event loop without Python `asyncio.Queue` overhead.
  - `cancel(&self)`: sets `closed = true` and wakes any blocked producer thread so `result_iter.close()` runs promptly when middleware drops the stream.
- **`RsgiMountProtocol` and `RsgiMountTransport` (`src/rs/vertebra-py/src/rsgi/http.rs`)**:
  - `#[pyclass(name = "RsgiMountProtocol", frozen, immutable_type)] pub struct RsgiMountProtocol` implements the full RSGI v1.6 HTTP surface (`__call__`, `__aiter__`/`__anext__`, `client_disconnect`, `response_empty`, `response_str`, `response_bytes`, `response_file`, `response_file_range`, `response_stream`). Instead of submitting directly to SHM, it records responses into a bounded Rust queue so root Python middleware can inspect or change status and headers first.
  - `response_stream(status, headers)` returns a `RsgiMountTransport` whose `send_bytes` / `send_str` return `RsgiReadyAwaitable` when below watermark and apply bounded backpressure when full; `close()` / `aclose()` marks stream end or client disconnect.
  - `next_event(&self, py: Python<'_>) -> PyResult<Py<PyAny>>` and `signal_exit(&self, py: Python<'_>, exc: Option<Py<PyAny>>)` drive the mount endpoint coroutine cleanly with zero Python shim classes.
- **Exports & stubs (`src/rs/vertebra-py/src/lib.rs`, `src/py/vertebra/_vertebra.pyi`)**:
  - Register `WsgiMountCapture`, `RsgiMountProtocol`, and `RsgiMountTransport` in `lib.rs` and declare full typed signatures in `_vertebra.pyi` verified immediately by `mypy.stubtest vertebra._vertebra`.
- **Edge cases**:
  - Non-`Exception` `BaseException` raised inside WSGI `run()` is caught and wrapped into `WsgiError` (matching `src/py/vertebra/server/_mount_pipeline.py:233`), never hanging the event loop consumer.
  - RSGI `response_file_range(status, headers, file_path, start, end)` preserves exact range semantics and rejects invalid ranges (`start > end`).
  - Existing direct `RsgiHttpProtocol` and `run_wsgi_callable` paths remain untouched.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Rust unit tests for `WsgiMountCapture` and `RsgiMountProtocol` | `wsgi/runner.rs`, `rsgi/http.rs` | Unary, file, streaming, backpressure, cancellation, and error propagation pass inside `cargo test -p vertebra-py`. |
| Python behavioral tests for `WsgiMountCapture` & `RsgiMountProtocol` | `test_mount_native_hooks.py` | Direct Python tests exercise `WsgiMountCapture` (unary, `WsgiFileWrapper`, streaming, cancel/`result_iter.close()`, `BaseException`) and `RsgiMountProtocol`/`RsgiMountTransport` (empty/str/bytes/file/file_range/stream/backpressure/disconnect/invalid range). |
| Serialized `EXT=core` rebuild & upstream `vertebra-py` tests (`t14`, `t18`, `t20`) | `mypy.stubtest`, `test_transport_and_request_fastpaths.py`, `test_native_test_response_sink.py`, `test_asgi_native_channel.py` | `make dev-ext EXT=core` succeeds cleanly, `mypy.stubtest vertebra._vertebra` exits `0`, and all four Python `vertebra-py` test suites pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --locked -q
make dev-ext EXT=core
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/server/test_transport_and_request_fastpaths.py src/py/tests/unit/server/test_native_test_response_sink.py src/py/tests/unit/server/test_asgi_native_channel.py src/py/tests/unit/server/test_mount_native_hooks.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/tests/unit/server/test_mount_native_hooks.py
```

## Acceptance Criteria

- [ ] `WsgiMountCapture`, `RsgiMountProtocol`, and `RsgiMountTransport` are implemented in Rust, exported in `lib.rs`, typed cleanly in `_vertebra.pyi`, and exercised directly by Python behavioral tests in `test_mount_native_hooks.py`.
- [ ] Serialized `make dev-ext EXT=core`, `cargo test -p vertebra-py`, `mypy.stubtest vertebra._vertebra`, and all four `vertebra-py` Python test suites (`t14`, `t18`, `t20`, `t22`) pass with zero warnings.
