---
type: Task
id: "ch06-performance-optimizations:t14"
chapter_id: ch06-performance-optimizations
title: "Cache asyncio._get_running_loop and delegate default native coroutine errors lazily"
description: "Cache asyncio._get_running_loop in asgi/batch.rs, accept optional Request metadata in drive_native_batch for lazy error extraction, narrow err_target across _responses.py, and guard placeholder targets in _exception_policy.py."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06-performance-optimizations:t11"
read_set:
  - "src/rs/vertebra-py/src/asgi/batch.rs:114-135"
  - "src/rs/vertebra-py/src/asgi/batch.rs:455-585"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:188-225"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:264-315"
  - "src/py/vertebra/_vertebra.pyi:905-915"
  - "src/py/vertebra/server/_responses.py:98-110"
  - "src/py/vertebra/server/_responses.py:255-270"
  - "src/py/vertebra/server/_responses.py:647-697"
  - "src/py/vertebra/server/_responses.py:766-836"
  - "src/py/vertebra/server/_exception_policy.py:528-560"
  - "src/py/tests/unit/server/test_asgi.py:1-120"
  - "src/py/tests/unit/server/test_asgi.py:1358-1391"
files:
  - src/rs/vertebra-py/src/asgi/batch.rs
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/_exception_policy.py
tests:
  - src/py/tests/unit/server/test_asgi.py
estimated_loc: 165
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-py-asgi-batch
    resource: src/rs/vertebra-py/src/asgi/batch.rs
    title: "PyO3 batch coroutine driver and loop lookup"
  - id: src-py-finalize
    resource: src/rs/vertebra-py/src/asgi/finalize.rs
    title: "PyO3 native response finalization and error formatting"
  - id: src-vertebra-pyi
    resource: src/py/vertebra/_vertebra.pyi
    title: "Core native extension typing stub"
  - id: src-server-responses
    resource: src/py/vertebra/server/_responses.py
    title: "Response coercion, _AsyncErrorStub, _submit_background_response_async, and _await_async_item"
  - id: src-exception-policy
    resource: src/py/vertebra/server/_exception_policy.py
    title: "Exception policy dispatch and validation error normalization"
tags:
  - performance
  - pyo3
  - async
  - rust
  - python
completed_at: 2026-12-10T01:08:23Z
blocked_reason: null
---

# Task t14: Cache `asyncio._get_running_loop` and Delegate Default Native Coroutine Errors Lazily

## Objective & Scope Boundary

Deliver the PyO3, stub, and response-helper foundation for `perf-13` (`REQ-18`) across `src/rs/vertebra-py/src/asgi/batch.rs` [^src-py-asgi-batch], `src/rs/vertebra-py/src/asgi/finalize.rs` [^src-py-finalize], `src/py/vertebra/_vertebra.pyi` [^src-vertebra-pyi], `src/py/vertebra/server/_responses.py` [^src-server-responses], and `src/py/vertebra/server/_exception_policy.py` [^src-exception-policy]. Run after `t11` finishes editing `asgi/finalize.rs`. Do not edit `server/_handler_spec.py`, `server/_dispatch.py`, or `server/worker.py` (owned by `t15`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/batch.rs:114-135`, `455-585`: Inspect `current_running_loop`, tuple unpacking, all three inline error sites (`lines 522-534`, `538-550`, `553-565`), and `CoroStep.Yielded`.
- `src/rs/vertebra-py/src/asgi/finalize.rs:188-225`, `264-315`: Inspect `prepare_native_error_response`, `ProtocolFinalizer.Native`, `log_error`, and `on_error`.
- `src/py/vertebra/_vertebra.pyi:905-915`: Inspect `drive_native_batch` item tuple annotation.
- `src/py/vertebra/server/_responses.py:98-110`, `255-270`, `647-697`, `766-836`: Inspect `_AsyncErrorStub`, `_guard_native_coro`, `_submit_background_response_async`, and `_await_async_item`.
- `src/py/vertebra/server/_exception_policy.py:528-560`: Inspect `_normalize_validation_error` formatting of `request.method` and `request.path`.
- `src/py/tests/unit/server/test_asgi.py:1-120`, `1358-1391`: Inspect `drive_native_batch` tests including raw 3-tuple exception logging expectations.

## Symbol & Signature Contracts

Update `src/rs/vertebra-py/src/asgi/batch.rs` [^src-py-asgi-batch]:

- Add `static ASYNCIO_GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>>` (from `pyo3.sync`).
- Rewrite `current_running_loop(py: Python<'_>) -> Option<Bound<'_, PyAny>>`:
  - Resolve `get_loop` via `ASYNCIO_GET_RUNNING_LOOP.get_or_try_init` importing `"asyncio"` and reading `"_get_running_loop"` once.
  - Call `let lp = get_loop.bind(py).call0().ok()?;` and return `if lp.is_none() { None } else { Some(lp) }`.
- In `drive_native_items_inline` (`lines 459-584`):
  - Accept 2-, 3-, or 4-tuples `(request_id, coro[, status_code[, request]])`. When `tup.len() >= 4`, bind `req_item = tup.get_item(3)?` and extract `req_opt: Option<&Bound<'_, Request>>` via `req_item.cast()` targeting `Request` with zero Python FFI attribute calls on the happy path.
  - Add a shared inline helper `handle_inline_native_error(py, request_id, &err, req_opt)` and call it consistently at ALL THREE inline error sites: `prepare_native_flushed_response` `Err` (`lines 522-534`), `try_submit_native_special` `Err` (`lines 538-550`), and `CoroStep.Error(err)` (`lines 553-565`).
  - Inside `handle_inline_native_error`: when `req_opt` is `Some(req_bound)`, lazily read `method = req.batch.node(req.index).method_name()` and `path = req.batch.path(req.index)` in Rust and call `prepare_native_error_response_logged(py, request_id, err, method, path)`. When `req_opt` is `None` (raw 2- or 3-tuple caller), preserve existing `log_app_exception(py, "Native", err, ...)` and `prepare_native_error_response(py, request_id, err)`.
  - In `CoroStep.Yielded(first_yielded)` (`lines 566-582`): compute `error_meta = req_opt.map(|rb| { let r = rb.get(); (r.batch.node(r.index).method_name(), r.batch.path(r.index).to_owned()) })` before dropping `Request` so `BatchSnapshot` is never pinned across `await`. Store `error_meta` in `ProtocolFinalizer.Native`.

Update `src/rs/vertebra-py/src/asgi/finalize.rs` [^src-py-finalize]:

- Add `error_meta: Option<(&'static str, String)>` to `ProtocolFinalizer.Native`.
- Add `static FORMAT_DEFAULT_NATIVE_ERROR_FN: PyOnceLock<Py<PyAny>>` lazily loading `vertebra.server._responses._format_default_native_error`.
- Add `pub(super) fn prepare_native_error_response_logged(py: Python<'_>, request_id: u64, err: &PyErr, method: &str, path: &str) -> FlushedProtocolResponse`:
  - When `err` is an instance of `PyException` (`pyo3.exceptions.PyException`):
    - Invoke `FORMAT_DEFAULT_NATIVE_ERROR_FN` with `(err.value(py), request_id, method, path)`.
    - When it returns a `Response`, extract `status`, `encode_headers_compact(&r.headers)`, and `r.body.to_vec()` into `FlushedProtocolResponse` (`_format_default_native_error` already ran `handle_exception_sync` including `classify_exception_logging`).
  - On fallback (non-`Exception` or helper failure), invoke `log_app_exception` with `AppExceptionContext { method: Some(method), path: Some(path), request_id: Some(request_id) }` and return `prepare_native_error_response(py, request_id, err)`.
- In `ProtocolFinalizer.log_error`: when `Self.Native { error_meta: Some(_), .. }` and `err` is an instance of `PyException`, skip eager `log_app_exception` because `ProtocolFinalizer.on_error` logs once via `prepare_native_error_response_logged`. Keep existing `log_app_exception` for `error_meta: None`.
- In `ProtocolFinalizer.on_error`: when `Self.Native { request_id, error_meta: Some((method, path)), .. }`, call `prepare_native_error_response_logged(py, *request_id, err, method, path.as_str())`. Keep `prepare_native_error_response` for `error_meta: None`.

Update `src/py/vertebra/_vertebra.pyi` [^src-vertebra-pyi]:

- Widen `drive_native_batch`'s `items` parameter union at line 909 to `Sequence[tuple[int, Awaitable[object]] | tuple[int, Awaitable[object], int] | tuple[int, Awaitable[object], int, Request]]` while keeping `(items, *, loop_obj=None) -> int` unchanged.

Update `src/py/vertebra/server/_responses.py` [^src-server-responses]:

- Add `_format_default_native_error(exc: Exception, request_id: int, method: str = "-", path: str = "-") -> Response`:
  - Lazily constructs `stub = _AsyncErrorStub(request_id, method, path)` only on failure and returns `handle_exception_sync(exc, stub, _DEFAULT_EXCEPTION_CONTEXT, coerce_response=_coerce_response)`.
  - Export `"_format_default_native_error"` in `__all__`.
- Widen `err_target: Request | _AsyncErrorStub | None` and add keyword-only `err_method: str = "-"`, `err_path: str = "-"` on BOTH `_submit_background_response_async` (`lines 647-656`) AND `_await_async_item` (`lines 766-775`):
  - Inside `_await_async_item`: forward `err_target=err_target, err_method=err_method, err_path=err_path` to `_submit_background_response_async` (`line 784`). Resolve `resolved_target = err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)` lazily only inside `if ctx.before_send:` branches and inside `except Exception as exc:`.
  - Inside `_submit_background_response_async`: resolve `resolved_target = err_target if err_target is not None else _AsyncErrorStub(request_id, err_method, err_path)` lazily only inside `if ctx.before_send:` branches.

Update `src/py/vertebra/server/_exception_policy.py` [^src-exception-policy]:

- In `_normalize_validation_error` (`lines 539-543`), check `request is not None and request.method and request.method != "-" and request.path and request.path != "-"` before formatting `"Validation failed for {method} {path}"`, falling back to `"Validation failed"` for placeholder stubs.

## Edge Cases & Error Semantics

- **4-tuple `drive_native_batch` errors (inline and suspended)**: Raising `NotFoundException`, `ParamValidationError`, `PermissionDeniedError`, or `RuntimeError` inline or after `await asyncio.sleep(0)` formats exact JSON responses and `ValidationException.detail` (`"Validation failed for GET /path"`). Unhandled 500s log once to `vertebra.server.exceptions` with real `method`, `path`, and `request_id`.
- **Raw 2- or 3-tuple `drive_native_batch` callers**: Callers omitting the 4th `Request` item keep `error_meta = None` and preserve existing `vertebra.server` logging with `protocol="Native"` and no `method`/`path` extras (`src/py/tests/unit/server/test_asgi.py:1360-1391`).
- **No `BatchSnapshot` retention across `await`**: On `CoroStep.Yielded`, Rust copies only `(&'static str, String)` into `ProtocolFinalizer.Native.error_meta` and drops `Request` immediately.
- **`asyncio.CancelledError`**: Remains a `BaseException` (not `Exception`), so `SteppedCoroutine.throw` propagates cancellation cleanly without calling `_format_default_native_error`.
- **Strict typing on `err_target`**: Narrowing `err_target` lazily in both `_await_async_item` and `_submit_background_response_async` keeps strict Mypy and Pyright green with zero casts.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/server/test_asgi.py`:

- Keep `test_drive_native_batch_exception_logs_exc_info_and_request_id` (`lines 1360-1391`) passing unchanged for raw 3-tuple callers.
- Add tests driving raw unguarded `async def` coroutines via 4-tuple `drive_native_batch([(req.request_id, coro, 200, req)], loop_obj=loop)` (both inline and suspended across `await asyncio.sleep(0)`) raising:
  1. `NotFoundException(detail="item missing")` — assert 404 JSON payload and zero error log records.
  2. `ParamValidationError("bad")` — assert 400 JSON with `"Validation failed for GET /items"` detail and zero error log records.
  3. `PermissionDeniedError("denied")` — assert 403 JSON response.
  4. `RuntimeError("boom")` — assert 500 JSON response logged once to `vertebra.server.exceptions` containing `"GET"`, `"/boom"`, and `request_id`.
  5. Unserializable return value (`object()`) — assert `prepare_native_flushed_response` `Err` returns 500 JSON logged once with real `method` and `path`.
- Verify a `weakref.ref(req)` drops to `None` while a 4-tuple `drive_native_batch` coroutine is suspended at an `asyncio.Event`.
- Verify repeated `drive_native_batch` calls inside a running loop reuse the cached `asyncio._get_running_loop` lookup.

## Verification

Rebuild the core extension and run Rust, Python, and static checks:

```bash
make dev-ext EXT=core
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_exception_policy.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server/_responses.py src/py/vertebra/server/_exception_policy.py src/py/tests/unit/server/test_asgi.py
uv run --no-sync mypy src/py/vertebra/server/_responses.py src/py/vertebra/server/_exception_policy.py
uv run --no-sync pyright src/py/vertebra/server/_responses.py src/py/vertebra/server/_exception_policy.py
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
```

## Acceptance Criteria

- [x] `current_running_loop` caches `asyncio._get_running_loop` in a `PyOnceLock` with zero module imports after first call.
- [x] 4-tuple `drive_native_batch` items extract `(method, path)` lazily only on error (all 3 inline error sites) or suspension, drop `Request` before awaiting, and format errors via `_format_default_native_error` with zero duplicate logging.
- [x] Raw 2- and 3-tuple `drive_native_batch` callers preserve existing `vertebra.server` error logging (`src/py/tests/unit/server/test_asgi.py:1360`).
- [x] `_await_async_item` and `_submit_background_response_async` accept `err_target: Request | _AsyncErrorStub | None` with strict Mypy and Pyright cleanliness, and `_normalize_validation_error` ignores placeholder `"-"`.
- [x] `make dev-ext EXT=core`, Clippy, Ruff, Mypy, Pyright, stubtest, and `test_asgi.py` pass cleanly.

## Notes & Discoveries

- `TransportNode.method_name()` in `vertebra-core` returns `&'static str`, so `ProtocolFinalizer.Native.error_meta` only allocates a single `String` for `path` on suspended coroutines and zero heap memory on inline completions.
- `ProtocolFinalizer.on_return` also routes `try_submit_native_special` and `prepare_native_flushed_response` errors through `prepare_native_error_response_logged` when `error_meta` is `Some((method, path))` so suspended 4-tuple coroutines returning unserializable payloads format a 500 JSON response and log once instead of escaping as unhandled task exceptions.
- `ProtocolFinalizer.log_error` skips eager logging for any `Self::Native { error_meta: Some(_), .. }` because `SteppedCoroutine` always invokes `on_error` immediately afterward, which logs once via `prepare_native_error_response_logged` for both `PyException` and non-`Exception` fallbacks.
- Under standalone `cargo test -p vertebra-py --lib`, `vertebra.server._responses` imports `Response` from the installed `_vertebra` extension `.so` rather than the test binary's `crate::response::Response`, so end-to-end `_format_default_native_error` `Response` downcasting is verified through `pytest` against the rebuilt `_vertebra` extension while the Rust unit test covers the non-`Exception` fallback path.

[^src-py-asgi-batch]: `src/rs/vertebra-py/src/asgi/batch.rs` — PyO3 batch coroutine driver and loop lookup.
[^src-py-finalize]: `src/rs/vertebra-py/src/asgi/finalize.rs` — PyO3 native response finalization and error formatting.
[^src-vertebra-pyi]: `src/py/vertebra/_vertebra.pyi` — Core native extension typing stub.
[^src-server-responses]: `src/py/vertebra/server/_responses.py` — Response coercion, _AsyncErrorStub, _submit_background_response_async, and _await_async_item.
[^src-exception-policy]: `src/py/vertebra/server/_exception_policy.py` — Exception policy dispatch and validation error normalization.
