---
type: Task
id: "ch04-vtb-run-logging-and-runtime:t07"
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Pass full Python exc_info tuples and request context in PyO3 log_app_exception"
description: "Update vertebra-py log_app_exception to pass full exc_info=(type, value, tb) tuples and request method, path, and request_id across ASGI, RSGI, WSGI, and native runners."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/asgi.rs:1166-1220"
  - "src/rs/vertebra-py/src/asgi.rs:2240-2385"
  - "src/rs/vertebra-py/src/asgi.rs:2450-2470"
  - "src/rs/vertebra-py/src/asgi.rs:2785-2825"
  - "src/rs/vertebra-py/src/asgi.rs:2950-3015"
  - "src/rs/vertebra-py/src/rsgi/http.rs:274-315"
  - "src/rs/vertebra-py/src/rsgi/http.rs:1120-1180"
  - "src/rs/vertebra-py/src/wsgi/pool.rs:395-415"
  - "src/rs/vertebra-py/src/wsgi/runner.rs:494-520"
files:
  - src/rs/vertebra-py/src/asgi.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/wsgi/pool.rs
  - src/rs/vertebra-py/src/wsgi/runner.rs
tests:
  - src/py/tests/unit/server/test_asgi.py
  - src/py/tests/unit/server/test_rsgi_protocol.py
  - src/py/tests/unit/server/test_wsgi.py
estimated_loc: 160
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:02:00Z"
commit: 448f508d
sources:
  - id: vtb-py-asgi
    resource: src/rs/vertebra-py/src/asgi.rs::log_app_exception
    title: "PyO3 protocol unhandled exception logger"
tags:
  - rust
  - pyo3
  - logging
  - asgi
  - rsgi
  - wsgi
---

# Pass Full Python `exc_info` Tuples and Request Context in PyO3 `log_app_exception`

## Objective & Scope Boundary

Fix `src/rs/vertebra-py/src/asgi.rs::log_app_exception` so every unhandled Python exception in ASGI, RSGI, WSGI, and native runners logs full `exc_info=(type, value, tb)` tuples plus `method`, `path`, and `request_id` on `logging.getLogger("vertebra.server")` without adding any allocation on the success path.[^vtb-py-asgi]

Out of scope: Python-side exception handlers or `HTTPException` routing (owned by `ch03`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi.rs:1166-1220`
- `src/rs/vertebra-py/src/asgi.rs:2240-2385`
- `src/rs/vertebra-py/src/asgi.rs:2450-2470`
- `src/rs/vertebra-py/src/asgi.rs:2785-2825`
- `src/rs/vertebra-py/src/asgi.rs:2950-3015`
- `src/rs/vertebra-py/src/rsgi/http.rs:274-315`
- `src/rs/vertebra-py/src/rsgi/http.rs:1120-1180`
- `src/rs/vertebra-py/src/wsgi/pool.rs:395-415`
- `src/rs/vertebra-py/src/wsgi/runner.rs:494-520`

## Contracts & Edge Cases

- `src/rs/vertebra-py/src/asgi.rs`:
  - Define:
    ```rust
    #[derive(Default, Clone, Copy)]
    pub(crate) struct AppExceptionContext<'a> {
        pub method: Option<&'a str>,
        pub path: Option<&'a str>,
        pub request_id: Option<u64>,
    }
    ```
  - Update `pub(crate) fn log_app_exception(py: Python<'_>, protocol_label: &str, err: &PyErr, ctx: AppExceptionContext<'_>)` in place (drop any separate pass-through wrapper):
    - Build `tb_obj = err.traceback(py).map_or_else(|| py.None().into_bound(py), |tb| tb.into_any())`.
    - Build `exc_info_tuple = (err.get_type(py), err.value(py), tb_obj)`.
    - Create `kwargs = PyDict::new(py)` with `kwargs.set_item(pyo3::intern!(py, "exc_info"), exc_info_tuple)`.
    - Populate `extra = PyDict::new(py)` with `"protocol": protocol_label`, plus `"method"`, `"path"`, `"request_id"` whenever `Some(...)`, and set `kwargs.set_item(pyo3::intern!(py, "extra"), extra)`.
    - Select message format:
      - When `method`, `path`, and `request_id` are all `Some`: `("Unhandled exception in %s application (%s %s, request_id=%s): %s", protocol_label, method, path, req_id, err.value(py))`.
      - When `method` and `path` are `Some` without `request_id`: `("Unhandled exception in %s application (%s %s): %s", protocol_label, method, path, err.value(py))`.
      - When only `request_id` is `Some`: `("Unhandled exception in %s application (request_id=%s): %s", protocol_label, req_id, err.value(py))`.
      - Otherwise: `("Unhandled exception in %s application: %s", protocol_label, err.value(py))`.
    - Call `logger.call_method(pyo3::intern!(py, "error"), args, Some(&kwargs))`.
  - Add zero-allocation error-path context helpers:
    - On `AsgiProtocol`: `pub(crate) fn error_context(&self) -> (Option<&'static str>, Option<&str>, u64)` reading `batch.node(index).method_name()`, `batch.path(index)`, and `self.request_id` when `AsgiBodySource::Snapshot { batch, index }` (else `(None, None, self.request_id)`).
    - On `ProtocolFinalizer`: `fn log_error(&self, py: Python<'_>, protocol_label: &str, err: &PyErr)` dispatching `Asgi(proto)` / `Rsgi(proto)` / `Native { request_id, .. }` / `StreamDone` to `log_app_exception` before calling `self.finalizer.take()` in `SteppedCoroutine::step_ptr()` (line 2374) and `SteppedCoroutine::throw()` (line 2462).
    - In `drive_asgi_targets_inline` (lines 2797, 2814): pass `AppExceptionContext { method: Some(snap.node(idx).method_name()), path: Some(snap.path(idx)), request_id: Some(snap.node(idx).correlation_id) }`.
    - In `drive_native_items_inline` (lines 2963, 2991, 2999, 3006): pass `AppExceptionContext { method: None, path: None, request_id: Some(request_id) }`.
- `src/rs/vertebra-py/src/rsgi/http.rs`:
  - Add `pub(crate) fn error_context(&self) -> (Option<&'static str>, Option<&str>, u64)` on `RsgiHttpProtocol` reading `RsgiBodySource::Snapshot { batch, index }`.
  - At lines 1134 and 1171, call `log_app_exception` with `method`, `path`, and `request_id` from `(snap, idx)`.
- `src/rs/vertebra-py/src/wsgi/pool.rs`:
  - At line 407, pass `AppExceptionContext { request_id: Some(flushed.request_id), ..Default::default() }` to `log_app_exception`.
- `src/rs/vertebra-py/src/wsgi/runner.rs`:
  - In `execute_single_wsgi_item` (lines 502-511): hold a cheap `Arc::clone(&snapshot)` (or borrow before move) so the `Err(err)` arm calls `log_app_exception` with `method: Some(snapshot.node(index).method_name())`, `path: Some(snapshot.path(index))`, and `request_id: Some(request_id)`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| ASGI inline exception | Sync-raising or single-step async ASGI app raising `RuntimeError("asgi boom")` on `GET /fail` | `vertebra.server` ERROR record has non-None `record.exc_info` (type `RuntimeError`, traceback present), message contains `GET /fail` and `request_id=`, `record.method == "GET"`, `record.path == "/fail"` |
| ASGI suspended coroutine exception | Async ASGI app awaits `asyncio.sleep(0)` then raises `ValueError("async boom")` on `POST /slow` | `vertebra.server` ERROR record includes full `exc_info` with traceback frame inside the handler and `POST /slow` context |
| RSGI exception | RSGI app raises `RuntimeError("rsgi boom")` on `GET /rsgi-fail` | `vertebra.server` ERROR record includes full `exc_info` and `GET /rsgi-fail` context |
| WSGI exception | WSGI app raises `KeyError("wsgi boom")` on `GET /wsgi-fail` | `vertebra.server` ERROR record includes full `exc_info` and `GET /wsgi-fail` context |
| `drive_native_batch` exception | Native coroutine raises `ZeroDivisionError` with `request_id=99` | `vertebra.server` ERROR record includes full `exc_info` and `request_id=99` |

## Verification

- Initial: Add `caplog` tests asserting `record.exc_info is not None` and `traceback` content in `src/py/tests/unit/server/test_asgi.py`, `src/py/tests/unit/server/test_rsgi_protocol.py`, and `src/py/tests/unit/server/test_wsgi.py`; run `uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_rsgi_protocol.py src/py/tests/unit/server/test_wsgi.py -k "exception or traceback" -q` and confirm failure before edits.
- Final: Rebuild the PyO3 extension with `make dev-ext EXT=core`, then run `uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_rsgi_protocol.py src/py/tests/unit/server/test_wsgi.py -q` and `cargo clippy --manifest-path src/rs/Cargo.toml -p _vertebra --all-targets -- -D warnings` and confirm exit `0`.

## Acceptance Criteria

- [ ] Maps to R7 (`REQ-11`).
- [ ] Unhandled exceptions in ASGI (inline and suspended), RSGI, WSGI, and native batch execution emit `logging.LogRecord` entries with complete 3-tuple `exc_info` and traceback objects.
- [ ] Log messages and `extra` attributes carry `method`, `path`, and `request_id` whenever available, with zero extra allocation on non-error requests.

[^vtb-py-asgi]: `src/rs/vertebra-py/src/asgi.rs::log_app_exception`

## Notes & Discoveries

- Clippy ran as `cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings`; `-p _vertebra` matches no package.
- `uv run` cannot lock `~/.cache/uv` in the worker sandbox. The extension was rebuilt with `UV_CACHE_DIR` set to a scratch directory, and pytest, ruff, and mypy ran from `.venv/bin`.
- `make lint` was not run; ruff, mypy, rustfmt, and package-scoped clippy ran on the touched files only.
- Tests added beyond the matrix: RSGI suspended, native suspended, and a second WSGI path. Caveats are in `knowledge/domains/server/limitations.md`.
