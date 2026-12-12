---
type: Task
id: "perf-headroom:ch04:t09"
chapter_id: ch04-python-request-path
title: Sync batch ladders check the memo first
description: The native sync ladders in Worker._process_native_batch and dispatch_batch send memo types straight to the JSON batch append and record Struct types at the JSON fall-through.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t08"]
read_set:
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_responses.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
files:
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_dispatch.py
tests:
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 195
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: worker-ladder
    resource: repo:src/py/vertebra/server/worker.py::Worker._process_native_batch
    title: "Worker sync ladder"
  - id: dispatch-ladder
    resource: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
    title: "dispatch_batch native sync ladder"
  - id: memo
    resource: repo:src/py/vertebra/server/_responses.py::_is_potential_special_return
    title: "Predicate the memo hit skips"
  - id: worker-test
    resource: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_worker_native_only_mixed_sync_async_bypasses_partition_batch
    title: "Worker batch test pattern"
tags: [dispatch, worker, msgspec, performance]
---

# ch04:t09 — Sync Batch Ladders Check the Memo First

## Objective & Scope Boundary

Sync handlers that return a `dict`, `list`, or plain Struct skip three `isinstance` checks and `_is_potential_special_return` on every request (R4.4) [^memo].
Only the native sync ladders change: `Worker._process_native_batch` [^worker-ladder] and the `use_native_batch_submit` branch of `dispatch_batch` [^dispatch-ladder].
Both ladders are read as they stand at the plan commit, after the mounted-app work that reshaped `dispatch_batch` and `Worker`. `worker.py::_resolve_app_middlewares` no longer passes `app=` to `build_builtin_middlewares`, because middleware reads `Request.app`; neither ladder changed for it.

## Bounded Read Manifest

- `src/py/vertebra/server/worker.py::Worker._process_native_batch` — re-read the sync `try` block from `spec.invoker(req)` to the JSON `append_raw`.
- `src/py/vertebra/server/_dispatch.py::dispatch_batch` — re-read the same ladder under `use_native_batch_submit`.
- `src/py/vertebra/server/_responses.py` — `_PLAIN_JSON_TYPES` and `_note_json_type` from t08.
- `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_worker_native_only_mixed_sync_async_bypasses_partition_batch` [^worker-test].

## Contracts & Edge Cases

1. Annotation step, as the chapter spec defines it, on `worker.py` and `_dispatch.py`:
   - Drop `from __future__ import annotations` from `worker.py`; quote `TYPE_CHECKING`-only names (`MiddlewareCallable`, `NextHandler`, `QueueService`, `DiscoveryDocument`), the enclosing class, and names defined later in the module. `_dispatch.py` already lacks the import and quotes its module-level annotations; confirm with `! rg -n '^from __future__' src/py/vertebra/server/_dispatch.py`.
   - Quote every annotation on `dispatch_batch._dispatch_sync_item`, `dispatch_batch._dispatch_rsgi_item`, and `dispatch_batch._dispatch_wsgi_item`. All three are unquoted at the plan commit. Each is defined once per item of its loop, so on 3.12 and 3.13 an unquoted annotation is evaluated per request.
   - Quote `request: "Request"` and the `"Response"` return on `_compile_worker_middleware_pipeline._worker_endpoint`; both are unquoted at the plan commit. `_build_middleware_batch_coros` compiles the pipeline once per batch when `dispatch_batch` gets `app_middleware=` without `app_middleware_pipeline=`, so the endpoint is rebuilt per batch. t10 edits this function next and keeps the quotes.
   - `worker.py` defines nested functions only in startup and event-loop setup code.
   - Run Mypy on both files, the nested-annotation check with `CHECK_FILE=src/py/vertebra/server/_dispatch.py` (it covers all four functions and is the proof their annotations are quoted), and `uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/framework -q -x` once.
   - Run `dispatch_compiled_thread_batch` five times. The step is done only when its median is not slower than t02's original-tree number by more than the spread. This case defines `_dispatch_sync_item` per item, so it is a direct comparison for that function only.
   - Then step 2.
2. In both ladders, directly after the `before_send` branch, add `elif type(raw) in _PLAIN_JSON_TYPES:` followed by the existing JSON `append_raw((req_id, status, encode_json_bytes(raw), _JSON_CONTENT_TYPE_COMPACT))`.
3. In both final `else` branches, after the `append_raw`, add `if isinstance(raw, msgspec.Struct): _note_json_type(type(raw))`.
4. Import `_PLAIN_JSON_TYPES` and `_note_json_type` from `vertebra.server._responses` beside the existing `_is_potential_special_return` import.
5. No memo type is a buffer, `str`, or `Response`, so moving it ahead of those branches changes no output.
6. Keep `_is_background_response` and `_DIRECT_SUBMIT_TYPES` reachable as attributes of `vertebra.server._dispatch`; the Rust classifier looks them up there.
7. If t08's keep rule restored its before files, `_PLAIN_JSON_TYPES` and `_note_json_type` do not exist. Step 2 then checks `type(raw) is dict or type(raw) is list`, steps 3 and 4 are dropped, and the Struct rows below assert today's output only. The keep rule still applies.

## Test Matrix

In `test_hotpath_dispatch_and_freethreaded.py`, using the Worker pattern from the read manifest and a `monkeypatch` on `_dispatch.submit_batch_raw` for `dispatch_batch`.
`_dispatch.py` and `worker.py` bind `_PLAIN_JSON_TYPES` by name at import, so patching `_responses` alone does not reach them. Extend t08's `fresh_json_type_memo` fixture to set the same `plain` dict on `vertebra.server._dispatch._PLAIN_JSON_TYPES` and `vertebra.server.worker._PLAIN_JSON_TYPES`; every row that checks memo contents uses it. `_handler_spec` gains the name in t10, which adds it to the fixture then.

| Test | Assertion |
| --- | --- |
| Worker sync Struct | Two batches with a plain Struct route: both items equal `(req_id, 200, encode_json_bytes(item), _JSON_CONTENT_TYPE_COMPACT)`; the type is in `_PLAIN_JSON_TYPES` after the first |
| Worker sync `dict` with `before_send` | Hook header present; the memo branch is not taken |
| Worker sync `to_fastpath_tuple` Struct | Still served by `_submit_coerced` with its own status and headers |
| `dispatch_batch` native sync Struct | Same JSON items through the patched `submit_batch_raw` |
| `dispatch_batch` sync `list` and `str` | `list` gives JSON; `str` still gives UTF-8 bytes without a content type |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/server/worker.py src/py/vertebra/server/_dispatch.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync mypy src/py/vertebra/server/worker.py src/py/vertebra/server/_dispatch.py
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_worker.py -q --tb=short
```

Benchmark: `dispatch_compiled_struct_batch` with the chapter's measurement protocol; the keep rule applies to it. `dispatch_compiled_batch` runs in the same interleaved protocol and must not be slower than its before median by more than the spread.

## Acceptance Criteria

- Neither `worker.py` nor `_dispatch.py` carries `from __future__ import annotations`, and the nested-annotation check passes for `_dispatch.py`, `_worker_endpoint` included.
- Every row passes.
- `dispatch_compiled_struct_batch` improves by more than the spread, or the memo checks are restored with the result recorded. The commit body records `dispatch_compiled_struct_batch`, `dispatch_compiled_batch`, and the annotation-step run of `dispatch_compiled_thread_batch`.

[^worker-ladder]: repo:src/py/vertebra/server/worker.py::Worker._process_native_batch
[^dispatch-ladder]: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
[^memo]: repo:src/py/vertebra/server/_responses.py::_is_potential_special_return
[^worker-test]: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_worker_native_only_mixed_sync_async_bypasses_partition_batch
