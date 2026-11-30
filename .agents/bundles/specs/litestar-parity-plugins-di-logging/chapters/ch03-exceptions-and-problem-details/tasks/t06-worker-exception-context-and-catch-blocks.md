---
type: Task
id: "ch03-exceptions-and-problem-details:t06"
chapter_id: ch03-exceptions-and-problem-details
title: "Worker exception context wiring and _process_batch catch-block fixes"
description: "Construct Worker's ExceptionDispatchContext from Vertebra app config, bypass drive_native_batch when custom handlers, hooks, or debug=True are active, route both silent catch blocks in Worker._process_batch through _exception_policy, and verify end-to-end ProblemDetailsPlugin and 500 logging."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03-exceptions-and-problem-details:t02"
  - "ch03-exceptions-and-problem-details:t05"
read_set:
  - "src/py/vertebra/server/_exception_policy.py:1-120"
  - "src/py/vertebra/server/worker.py:370-450"
  - "src/py/vertebra/server/worker.py:930-1095"
  - "src/py/vertebra/framework/_app.py::Vertebra"
  - "src/py/vertebra/framework/problem_details.py::ProblemDetailsPlugin"
files:
  - src/py/vertebra/server/worker.py
tests:
  - src/py/tests/unit/server/test_worker_exceptions.py
estimated_loc: 140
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
created_at: "2026-11-30T17:04:00Z"
updated_at: "2026-11-30T17:04:00Z"
sources:
  - id: vtb-worker
    resource: "src/py/vertebra/server/worker.py::Worker._process_batch"
    title: "Worker single-pass native batch loop and silent catch blocks at 984-987 and 1035-1037"
  - id: research-dossier
    resource: ".agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md"
    title: "Worker hot-path catch-block audit"
tags:
  - worker
  - exceptions
  - problem-details
  - hot-path
commit: 448f508d
---

# Worker exception context wiring and _process_batch catch-block fixes

## Objective & Scope Boundary

Wire `ExceptionDispatchContext` into `Worker.__init__` and `Worker._process_batch` in `src/py/vertebra/server/worker.py`, eliminating the remaining two silent catch blocks (`worker.py:984-987` and `worker.py:1035-1037`), applying `before_send` hooks on normal fast-path responses when configured, and verifying end-to-end `Vertebra` + `ProblemDetailsPlugin` + `after_exception` + `before_send` + `debug=True` behavior through `Worker._process_batch`.

**Out of scope**:
- Worker subprocess logging bootstrap (`supervisor/_worker.py`) and Rust `main.rs` embedded worker init (owned by `ch04-vtb-run-logging-and-runtime`).
- `_dispatch.py` internals (already completed in `t05`).

## Bounded Read Manifest

- `src/py/vertebra/server/_exception_policy.py:1-120` — `ExceptionDispatchContext`, `handle_exception_sync`, `handle_exception_async`, `apply_before_send_sync`.
- `src/py/vertebra/server/worker.py:370-450` — `Worker.__slots__` and `Worker.__init__`.
- `src/py/vertebra/server/worker.py:930-1095` — `Worker._process_batch` native single-pass loop (`all_sync_native` / `native_only`) and fallback `dispatch_batch` call.
- `src/py/vertebra/framework/_app.py::Vertebra` — `exception_handlers`, `after_exception`, `before_send`, `debug`, and `_type_encoders` attributes.
- `src/py/vertebra/framework/problem_details.py::ProblemDetailsPlugin` — RFC 9457 plugin for end-to-end worker tests.

## Symbol & Signature Contracts

### Module `src/py/vertebra/server/worker.py`

- Add `"_exception_context"` to `Worker.__slots__`.
- In `Worker.__init__`:
  - Build `self._exception_context: ExceptionDispatchContext` from `app_obj` (when provided or passed as `handlers`) plus `error_handler`:
    ```python
    self._exception_context = ExceptionDispatchContext(
        exception_handlers=dict(getattr(app_obj, "exception_handlers", {}) or {}),
        after_exception=tuple(getattr(app_obj, "after_exception", ()) or ()),
        before_send=tuple(getattr(app_obj, "before_send", ()) or ()),
        debug=bool(getattr(app_obj, "debug", False)),
        error_handler=self._error_handler,
        type_encoders=getattr(app_obj, "_type_encoders", None),
    )
    ```
  - Keep `self._error_handler` populated for backward compatibility with existing callers/tests.
- In `Worker._process_batch` (`all_sync_native` / `native_only` fast path):
  - Compute `has_before_send = bool(self._exception_context.before_send)`.
  - Compute batch eligibility `can_use_drive_native = not all_sync_native and self._error_handler is None and not self._exception_context.has_custom_pipeline and getattr(loop_pool, "size", 1) == 1`.
  - Compute per-request `effective_ctx = self._exception_context.merge_route(spec.exception_context)` so app-level handlers, hooks, `debug`, and `error_handler` apply even when `spec.exception_context` is `None`.
  - **Catch block 1 (`worker.py:984-987`, async pre-invoke)**:
    - Replace raw `build_error_response(exc, req, self._error_handler, Response)` with centralized exception handling: if `effective_ctx.has_async_exception_hooks`, schedule an async coroutine awaiting `handle_exception_async(exc, req, effective_ctx, vr_cls=Response)` and submitting the response; otherwise call `handle_exception_sync(exc, req, effective_ctx, vr_cls=Response)` and submit.
  - **Async dispatch branch (`worker.py:988-1007`)**:
    - Use `drive_native_batch` only when `can_use_drive_native and not effective_ctx.has_custom_pipeline`, wrapping `coro` at the dispatch site via `_guard_native_coro(coro, _AsyncErrorStub(req_id, getattr(req, "method", "-"), getattr(req, "path", "-")), effective_ctx)` (imported from `_dispatch.py`) so bare `HTTPException` and unmapped 500 crashes follow `_exception_policy` while keeping `compile_handler_spec` flattened.
    - Whenever `effective_ctx.has_custom_pipeline` is `True` (custom `exception_handlers`, `after_exception`, `before_send`, `debug=True`, or `error_handler`), route through `_await_async_item` passing the real `req` (`err_target = req`) and `exception_context=effective_ctx` so user handlers, hooks, and `create_debug_response` `Accept` negotiation receive full headers, query, path params, and body.
  - **Normal sync fast path with `before_send`**:
    - When `not effective_ctx.before_send`: keep the zero-allocation `raw_items` / `submit_batch_raw` fast path completely untouched.
    - When `effective_ctx.before_send` is non-empty: coerce `raw` to `Response`, then schedule async `apply_before_send_async` only when `effective_ctx.has_async_before_send` is `True`; otherwise run `apply_before_send_sync(resp, req, effective_ctx.before_send, vr_cls=Response)` inline and submit via `submit_response` (keeping sync `before_send` off the event loop even when an unrelated exception handler is `async def`).
  - **Catch block 2 (`worker.py:1035-1037`, sync invoke)**:
    - Replace raw `build_error_response(exc, req, self._error_handler, Response)` with centralized exception handling: schedule `handle_exception_async` when `effective_ctx.has_async_exception_hooks` is `True`, otherwise run `handle_exception_sync`.
  - **Fallback `dispatch_batch` call (`worker.py:1077-1089`)**:
    - Pass `exception_context=self._exception_context` into `dispatch_batch(...)`.

## Edge Cases & Error Semantics

- `Worker` initialized with a raw `dict[int, Callable]` handler map (without a `Vertebra` app instance) builds an empty `ExceptionDispatchContext(error_handler=error_handler)` so `HTTPException` 4xx and unmapped 500 logging still work cleanly.
- Unmatched `handler_id` in `Worker._process_batch` (`worker.py:978-980`): check whether `get_exception_handler(self._exception_context.exception_handlers, _SYNTHETIC_NOT_FOUND) is not None` or `bool(self._exception_context.before_send)` or `bool(self._exception_context.after_exception)`. When true, flush pending `raw_items` if needed and route a synthetic `NotFoundException()` through scheduled `handle_exception_async` when `self._exception_context.has_async_exception_hooks` is `True`, or `handle_exception_sync` otherwise. When false, keep the fast `append_raw((req_id, 404, b"not found"))` path.
- When `raw_items` holds earlier successful responses and a later request raises an exception, flush earlier `raw_items` via `submit_batch_raw(raw_items)`. Submit the failing request's error response so no batch item is dropped.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Silent catch block regression: sync `Worker._process_batch` crash | `Vertebra` sync route raising `RuntimeError("worker boom")` processed via `Worker._process_batch` | Submits 500 JSON response; `caplog` records 1 `ERROR` with `exc_info`, `method`, `path`, and `request_id` |
| Silent catch block regression: async pre-invoke `Worker._process_batch` crash | Async route whose sync guard or param extractor raises `RuntimeError("pre-invoke boom")` in `Worker._process_batch` | Submits 500 JSON response; `caplog` records 1 `ERROR` with `exc_info` |
| End-to-end `ProblemDetailsPlugin` through `Worker._process_batch` | `Vertebra` with `ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True, exception_to_problem_detail_map={DomainOutage: ...}))` | `NotFoundException` returns RFC 9457 404 with 0 logs; `DomainOutage` (503) returns RFC 9457 503 with 1-line summary (`exc_info is None`) |
| `after_exception` + sync `before_send` with async exception handler | `Vertebra` with sync `before_send`, `after_exception`, and an `async def` 400 exception handler, handling 200 and 400 requests | Sync `before_send` executes inline on 200 without event-loop offload; header appears on 200 and 400; `after_exception` fires once on 400 and zero times on 200 |
| `debug=True` + `Accept: text/plain` on async route | `Vertebra(debug=True)` async route raising `ValueError("bad state")` with `Accept: text/plain` | Runs via `_await_async_item` with real `Request`; returns `text/plain` plain Python traceback (no Rich box characters) |
| Custom sync & async 404 handler / Problem Details on unmatched route | Unknown `handler_id` processed by `Worker._process_batch` on apps with `ProblemDetailsPlugin(enable_for_all_http_exceptions=True)` and with an `async def` 404 handler | Returns RFC 9457 404 or async custom 404 response with 0 tracebacks |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/server/test_worker_exceptions.py -q` fails on silent catch blocks in `Worker._process_batch`.
- Final: `uv run --no-sync pytest src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_runner.py -q && make lint-py` exits `0`.

## Acceptance Criteria

- [ ] Maps to `CH03-R6` (`REQ-09`).
- [ ] Both silent catch blocks in `Worker._process_batch` (`984-987`, `1035-1037`) route through `_exception_policy`.
- [ ] `Worker.__init__` builds `ExceptionDispatchContext` from `Vertebra` and passes it through `_process_batch` and `dispatch_batch`.
- [ ] Hook-free native batches keep the zero-allocation `submit_batch_raw` fast path intact.
- [ ] Tests pass and `make lint-py` is clean.

## Notes & Discoveries

- Handling unmatched `handler_id` through `ProblemDetailsPlugin` when `404`/`NotFoundException` is mapped avoids a jarring mismatch where handler-raised 404s return `application/problem+json` while unknown routes return plain `b"not found"`.
- `Worker.__init__` builds the context through `_build_exception_context`, which reads hooks only from `Vertebra` instances. `supervisor/_worker.py` passes Litestar, FastAPI, and Flask apps as `app_obj`, and their `exception_handlers`, `after_exception`, `before_send`, and `debug` attributes have different call signatures.
- The context reads the public `Vertebra.type_encoders` property instead of `_type_encoders`.
- The per-request context comes from the memoized `_resolve_exception_context(base_ctx, None, spec.exception_context)`, which returns the same value as `merge_route` without building a struct per request.
- The catch blocks, the unmatched-404 path, and the `before_send` path reuse `_submit_exception`, `_submit_with_before_send`, and `_has_custom_not_found` from `_dispatch.py`. `build_error_response` is no longer imported by `worker.py`.
- Both former catch blocks already logged through the policy after `t05`, because `build_error_response` delegates to `handle_exception_sync`. The new tests that fail on the pre-change worker are the app-level handler, hook, `debug`, Problem Details, unmatched-404, and guarded `drive_native_batch` cases.
- `test_worker_native_only_mixed_sync_async_bypasses_partition_batch` now emits one "never awaited" `RuntimeWarning`, because its `drive_native_batch` double closes the guard wrapper before it starts. That test file is outside this task.
- `make lint` exits 2 at the mypy step on 11 errors in four test files this task does not own (`test_openapi_asyncapi_plugins.py`, `test_queue_worker_and_scheduler.py`, `test_runner.py`, `test_hotpath_dispatch_and_freethreaded.py`). Pyright, `check_extras`, `check_package_metadata`, Clippy, and stubtest did not run inside `make lint`. Ruff and mypy report nothing for `worker.py` and `test_worker_exceptions.py`, and a direct Pyright run on `worker.py` is clean.
