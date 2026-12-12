---
type: Task
id: "ch04:t19"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Remove dispatch_batch submit= seam and land Python dispatch fast paths"
description: "Delete submit= and submit_raw= test seams from dispatch_batch, migrate test suites to TestResponseSink, wire capped sync return memo, make middleware partials lazy, guard async storage resolution, and skip inspect.isawaitable for plain types."
worksheet_format: full
status: stable
state: pending
priority: P0
verification_strategy: characterization
depends_on:
  - "ch04:t11"
  - "ch04:t15"
  - "ch04:t17"
  - "ch04:t18"
  - "ch04:t22"
read_set:
  - "src/py/vertebra/server/_dispatch.py:205-365"
  - "src/py/vertebra/server/_dispatch.py:505-590"
  - "src/py/vertebra/server/_dispatch.py:685-880"
  - "src/py/vertebra/server/worker.py:1080-1105"
  - "src/py/vertebra/server/worker.py:1350-1375"
  - "src/py/tests/unit/server/test_rsgi_protocol.py:320-350"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/worker.py
tests:
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_e2e.py
  - src/py/tests/unit/server/_server_doubles.py
  - src/py/tests/unit/server/test_vertebra_mount.py
  - src/py/tests/unit/server/test_rsgi_protocol.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/security/test_policy_authorization_and_di_guards.py
  - src/py/tests/unit/telemetry/test_plugin.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: py-dispatch
    resource: "repo:src/py/vertebra/server/_dispatch.py::dispatch_batch"
    title: "Worker batch dispatch loop and middleware invocation"
  - id: py-worker
    resource: "repo:src/py/vertebra/server/worker.py"
    title: "Worker loop invoking dispatch_batch"
tags:
  - dispatch
  - performance
  - clean-break
---

# ch04:t19 — Remove `dispatch_batch` `submit=` Seam and Land Python Dispatch Fast Paths

## Objective & Scope Boundary

Remove the `submit=` and `submit_raw=` test callback parameters and duplicated non-native fallback branches from `dispatch_batch` and `worker.py`, migrating all 12 unit test files (including `test_rsgi_protocol.py`) onto native Rust `TestResponseSink` from `ch04:t18` (built at `ch04:t22`)[^py-dispatch][^py-worker]. In the same pass on `_dispatch.py`, wire `_classify_return_type` (`ch04:t17`) for capped sync return dispatch, build middleware coercion `functools.partial` objects lazily only inside error branches, guard `_resolve_async_storage_for_middleware` so non-storage requests skip coroutine allocation, and skip `inspect.isawaitable` for exact plain Python types.

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py:205-365` — `_run_worker_middleware_request`, middleware coercion partials, storage resolution await, and `inspect.isawaitable` check.
- `src/py/vertebra/server/_dispatch.py:505-590` — sync batch dispatch loop, `use_native_batch_submit` branch, and sync return type dispatch.
- `src/py/vertebra/server/_dispatch.py:685-880` — `dispatch_batch` signature, `active_submit`/`active_submit_raw` plumbing, and async dispatch loop.
- `src/py/vertebra/server/worker.py:1080-1105` and `1350-1375` — `dispatch_batch(...)` call sites in `worker.py`.
- `src/py/tests/unit/server/test_rsgi_protocol.py:320-350` — `dispatch_batch(plan, mounts, pool, submit=on_submit)` call site.

## Symbol & Signature Contracts

1. **Remove `submit=` and `submit_raw=` seams (`_dispatch.py`, `worker.py`)**:
   - Remove `submit` and `submit_raw` parameters from `dispatch_batch(...)` and internal `_dispatch_sync_group` / `_dispatch_async_group` helpers; always dispatch through the native Rust submission path (`submit_batch_raw` / `submit_stream_frame`).
   - Update `worker.py` call sites to omit `submit=` and `submit_raw=`.
   - Delete dead `if use_native_batch_submit:` / `else:` branch duplication so the hot loop always runs the single native Rust batch submission path.
   - Keep `_run_worker_middleware_request`'s internal submission parameter (defaulting to native submit) only as needed by `server/_mount_pipeline.py` until `ch04:t23` replaces `_mount_pipeline.py` (check `src/py/vertebra/server/_mount_pipeline.py:150` so `ch04:t19` does not break `_mount_pipeline.py`).
2. **Capped sync return memo (`_dispatch.py`)**:
   - Import `_classify_return_type` and kind constants from `vertebra.server._responses`.
   - In the sync handler dispatch loop, classify `type(result)` via `_classify_return_type(type(result))` instead of running a multi-branch `isinstance` cascade on every return value.
3. **Lazy middleware partials (`_dispatch.py`)**:
   - Inside `_run_worker_middleware_request`, do not construct `functools.partial(_coerce_... )` upfront on every request. Build the coercion callback only inside the `except Exception:` / error-handling path when an exception actually occurs.
4. **Guarded storage-resolve await (`_dispatch.py`)**:
   - Before awaiting `_resolve_async_storage_for_middleware(request, result)`, check synchronously whether the returned object or request context actually carries deferred storage resolution (`isinstance(result, _StorageDeferredTypes)` or flag check). Normal non-storage middleware requests then execute zero extra coroutine allocations or `await` hops.
5. **Skip `inspect.isawaitable` for plain types (`_dispatch.py`)**:
   - Define `_NON_AWAITABLE_TYPES = frozenset({Response, dict, list, str, bytes, int, float, bool, type(None), tuple})` (plus `RawJsonResponse` and `RawMsgPackResponse` from `ch03`).
   - Before calling `inspect.isawaitable(result)`, check `type(result) not in _NON_AWAITABLE_TYPES and inspect.isawaitable(result)`.
6. **Test suite migration**:
   - Update all 12 test files that passed `submit=` or `submit_raw=` to `dispatch_batch(...)` (including `src/py/tests/unit/server/test_rsgi_protocol.py:336-341`) to wrap the call in `with TestResponseSink() as sink:` and assert against `sink.responses` or `sink.raw_responses`.
   - Keep PEP 585/604 types and zero inline `#` comments in Python.

## Edge Cases & Error Semantics

- **`MiddlewareMountRunner` compatibility prior to `ch04:t23`**: `src/py/vertebra/server/_mount_pipeline.py:150` calls `_run_worker_middleware_request(self._chain, request, self._context, submit)`. Keep that helper signature working cleanly (defaulting `submit=None` to native submit when omitted) so `test_mount_pipeline.py` stays green after `ch04:t19`.
- **Custom awaitable objects**: Objects whose exact type is not in `_NON_AWAITABLE_TYPES` (including coroutines, `asyncio.Future`, custom `__await__` classes, and `dict`/`list` subclasses implementing `__await__`) still reach `inspect.isawaitable(result)` and are awaited normally.
- **Exception handling inside middleware**: Lazy coercion partials must produce identical status codes, headers, and serialized error bodies when middleware or endpoints raise `HTTPException` or unhandled exceptions.

## Public-Seam Test Blueprint

- Migrate existing tests in all 12 test files under `tests:` to `TestResponseSink` and add focused assertions in `test_dispatch.py` covering:
  - Plain types (`dict`, `list`, `str`, `bytes`, `Response`, `None`) bypassing `inspect.isawaitable`.
  - Custom `__await__` object still awaited cleanly.
  - Middleware exception coercion producing identical error responses with lazy partial creation.
  - Sync dispatch exercising `_classify_return_type` across repeated and novel return types.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_e2e.py src/py/tests/unit/server/test_vertebra_mount.py src/py/tests/unit/server/test_rsgi_protocol.py src/py/tests/unit/server/test_mount_pipeline.py src/py/tests/unit/framework/test_native_middleware_and_logging.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/security/test_policy_authorization_and_di_guards.py src/py/tests/unit/telemetry/test_plugin.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py src/py/tests/unit/server/test_rsgi_protocol.py
uv run --no-sync mypy src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py
```

## Acceptance Criteria

- [ ] `dispatch_batch` no longer accepts `submit=` or `submit_raw=` and contains zero duplicated non-native fallback branches.
- [ ] Sync return dispatch uses `_classify_return_type`, middleware coercion partials are lazy, storage resolution awaits only when needed, and plain types skip `inspect.isawaitable`.
- [ ] All 12 migrated test files (including `test_rsgi_protocol.py`) and `test_mount_pipeline.py` pass with zero Ruff or Mypy errors.

## Notes & Discoveries

- Verify with `rg "dispatch_batch\(" src/py/tests/` during execution that no leftover `submit=` argument remains anywhere in the repository.
