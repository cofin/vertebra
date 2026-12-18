---
type: Task
id: "ch01:t04"
chapter_id: ch01-cli-and-logging
title: "Attach request context on StreamDone and ResponseStream logs (#439)"
description: "Propagate request_id, method, and path through ProtocolFinalizer::StreamDone and ResponseStream error logging in vertebra-py so async stream failures emit complete records."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t01"
  - "ch01:t03"
read_set:
  - "src/rs/vertebra-py/src/asgi/finalize.rs:305-327"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:539-691"
  - "src/rs/vertebra-py/src/asgi/batch.rs:547-646"
  - "src/rs/vertebra-py/src/asgi/stepped.rs:47-60"
  - "src/rs/vertebra-py/src/asgi/stepped.rs:136-152"
  - "src/rs/vertebra-py/src/asgi/stepped.rs:192-202"
  - "src/py/tests/unit/server/test_asgi.py:1321-1415"
files:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/asgi/batch.rs
  - src/rs/vertebra-py/src/asgi/stepped.rs
tests:
  - src/py/tests/unit/server/test_asgi.py
estimated_loc: 115
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: pyo3-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::ProtocolFinalizer"
    title: "ProtocolFinalizer variants and log_app_exception"
  - id: pyo3-batch
    resource: "repo:src/rs/vertebra-py/src/asgi/batch.rs::drive_native_items_inline"
    title: "Inline native coroutine driver and ResponseStream spawn"
  - id: pyo3-stepped
    resource: "repo:src/rs/vertebra-py/src/asgi/stepped.rs::SteppedCoroutine"
    title: "SteppedCoroutine transition to StreamDone"
  - id: asgi-tests
    resource: "repo:src/py/tests/unit/server/test_asgi.py::test_drive_native_batch_exception_logs_exc_info_and_request_id"
    title: "PyO3 ASGI and native exception logging tests"
tags:
  - rust
  - pyo3
  - logging
  - issue-439
completed_at: 2026-12-16T01:10:28Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve part 1 of GitHub issue `#439` in `vertebra-py` (`src/rs/vertebra-py/src/asgi/`) by propagating `request_id`, `method`, and `path` through `ProtocolFinalizer::StreamDone`, `try_submit_native_special`, and `ResponseStream` inline error paths so native stream and post-handoff coroutine errors emit complete `vertebra.server` log records matching ASGI/RSGI dispatch.

Scope boundaries:
- Keep `StreamDone` GC-safe (`__traverse__` in `stepped.rs` has no new `Py<T>` fields).
- Do not modify `wsgi/pool.rs` or `vertebra-http/src/main.rs` here (handled in `ch01:t05`).
- Preserve existing `test_drive_native_batch_exception_logs_exc_info_and_request_id` behavior when `Request` is omitted in 3-tuples (`(request_id, coro, status)`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/finalize.rs:305-327,539-691` — `try_submit_native_special`, `ProtocolFinalizer`, `log_error`, `AppExceptionContext`[^pyo3-finalize]
- `src/rs/vertebra-py/src/asgi/batch.rs:547-646` — `drive_native_items_inline` `StreamCoro` and `ProtocolFinalizer::Native` setup[^pyo3-batch]
- `src/rs/vertebra-py/src/asgi/stepped.rs:47-60,136-152,192-202` — `StreamDone` transition in `step_ptr` and `throw`, and `StreamDone` pattern arm in `__traverse__`[^pyo3-stepped]
- `src/py/tests/unit/server/test_asgi.py:1321-1415` — ASGI and native exception logging assertions[^asgi-tests]

## Symbol & Signature Contracts

1. **`ProtocolFinalizer::StreamDone` (`src/rs/vertebra-py/src/asgi/finalize.rs`)**:
   - Change `StreamDone` from unit variant to:
     ```rust
     StreamDone {
         request_id: Option<u64>,
         method: Option<Cow<'static, str>>,
         path: Option<String>,
     }
     ```
   - Add `pub(super) fn into_stream_done(&self, py: Python<'_>) -> Self` on `ProtocolFinalizer` extracting `(method, path, request_id)` from `Asgi`, `Rsgi`, or `Native` (`error_meta` + `request_id`) and forwarding into `Self::StreamDone { request_id, method, path }`.
   - In `ProtocolFinalizer::log_error`, update the `Self::StreamDone` arm to pass `AppExceptionContext { method: method.as_deref(), path: path.as_deref(), request_id: *request_id }`.
2. **`try_submit_native_special` (`src/rs/vertebra-py/src/asgi/finalize.rs`)**:
   - Add optional `error_meta: Option<(&str, &str)>` (or `req_opt` coordinates) helper/parameter so `AfterSubmit` logs `method` and `path` alongside `request_id` when available.
3. **`SteppedCoroutine` (`src/rs/vertebra-py/src/asgi/stepped.rs`)**:
   - In `step_ptr` and `throw` where `fin.on_return(py, ...)` returns `Some(followup_coro)`, set `self.finalizer = Some(fin.into_stream_done(py))` instead of bare `ProtocolFinalizer::StreamDone`.
   - In `SteppedCoroutine::__traverse__` (`src/rs/vertebra-py/src/asgi/stepped.rs:199`), update the match arm from `Some(ProtocolFinalizer::Native { .. } | ProtocolFinalizer::StreamDone) | None => {}` to `Some(ProtocolFinalizer::Native { .. } | ProtocolFinalizer::StreamDone { .. }) | None => {}`.
4. **`drive_native_items_inline` (`src/rs/vertebra-py/src/asgi/batch.rs`)**:
   - Extract `req_meta: Option<(Cow<'static, str>, String)>` once from `req_opt`.
   - Pass `req_meta` into `ResponseStream` inline error logging (`log_app_exception` at line 553) and into `ProtocolFinalizer::StreamDone { request_id: Some(request_id), method, path }` at line 571.

## Edge Cases & Error Semantics

- **3-tuple calls without `Request`**: When `drive_native_batch` is given `(request_id, coro, status)` without a `Request` object, `method` and `path` remain `None`, preserving `test_drive_native_batch_exception_logs_exc_info_and_request_id`.
- **4-tuple calls with `Request`**: Both inline and suspended `ResponseStream` / `StreamDone` coroutine failures must include `protocol`, `request_id`, `method`, and `path` on the `vertebra.server` `LogRecord.extra` and formatted message.
- **Native `log_error` with `error_meta: Some(_)`**: Keep existing skip in `ProtocolFinalizer::log_error` so `on_error` -> `prepare_native_error_response_logged` does not double-log.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/server/test_asgi.py`**:
  - Add `@pytest.mark.anyio` test covering a native handler returning an async `ResponseStream` / streaming generator that fails inline or after suspending when invoked via `drive_native_batch([(req.request_id, handler(), 200, req)])`, asserting `vertebra.server` logs `exc_info`, `request_id`, `method`, and `path` in `record.__dict__` and message.
  - Add Rust unit test in `src/rs/vertebra-py/src/asgi/finalize.rs` verifying `ProtocolFinalizer::into_stream_done` preserves `request_id`, `method`, and `path` across `Native` and `StreamDone::log_error`.

## Verification

- `uv run --no-sync maturin develop --uv -m src/rs/vertebra-py/Cargo.toml`
- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py`
- `uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py -q --tb=short`

## Acceptance Criteria

- `StreamDone`, `ResponseStream`, and `try_submit_native_special` log `request_id`, `method`, and `path` whenever request metadata is present.
- Existing 3-tuple native batch tests without `Request` continue passing unchanged.
- `vertebra-py` Rust unit tests, Clippy, and `test_asgi.py` pass after rebuilding `_vertebra`.

## Notes & Discoveries

- `dispatch-and-runtime-logging-limitations.md` lines 96-97 explicitly recorded that `ProtocolFinalizer::StreamDone` logged `AppExceptionContext::default()` and `Native` dropped `method`/`path` in `StreamDone` handoffs; updated in `dispatch-and-runtime-logging-limitations.md`.
- `ProtocolFinalizer::into_stream_done` takes `self` by value (instead of `&self`) to satisfy `clippy::wrong_self_convention` and move `error_meta` without cloning.
- `uv run --no-sync maturin develop --uv -m src/rs/vertebra-py/Cargo.toml` installs `vertebra_py` into site-packages without updating `src/py/vertebra/_vertebra*.so`; root `uv run --no-sync maturin develop --uv` (per `Makefile` `dev-ext EXT=core`) updates `_vertebra` from `pyproject.toml`.
- `cargo test -p vertebra-py` requires the `Makefile` `rust_test_env` (`PYTHONPATH`, `PYTHONHOME`, `LD_LIBRARY_PATH`, `PYO3_PYTHON`) so embedded Python tests resolve `vertebra.*` and `.venv` packages.
- `make lint` was not run globally because `_lint-fix` mutates repo-wide files while sibling tasks are in progress; targeted checks (`cargo fmt --all -- --check`, `cargo clippy -p vertebra-py --all-targets -- -D warnings`, `ruff check`, `ruff format --check`, `mypy`, `mypy.stubtest vertebra._vertebra`) passed on all touched files.
