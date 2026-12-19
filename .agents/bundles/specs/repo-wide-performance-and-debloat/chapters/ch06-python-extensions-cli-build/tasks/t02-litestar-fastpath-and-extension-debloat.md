---
type: Task
id: "ch06:t02"
chapter_id: ch06-python-extensions-cli-build
title: "Accelerate Litestar direct plans and consolidate Litestar extension modules"
description: "Cache litestar.concurrency lookup, prioritize plain JSON serialization, skip unnecessary AsyncExitStack/upload cleanup, and remove 1,000-1,300 duplicated LOC across extensions/litestar/."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/extensions/litestar/_direct_plan.py
  - src/py/vertebra/extensions/litestar/_responses.py
  - src/py/vertebra/extensions/litestar/fastpath.py
  - src/py/vertebra/extensions/litestar/offload.py
  - src/py/vertebra/extensions/litestar/plugin.py
  - src/py/vertebra/extensions/litestar/store.py
  - src/py/vertebra/extensions/litestar/queues/backend.py
  - src/py/vertebra/extensions/litestar/queues/shm_backend.py
  - src/py/vertebra/extensions/litestar/security/ingress.py
  - src/py/vertebra/extensions/litestar/security/jwt.py
files:
  - src/py/vertebra/extensions/litestar/_direct_plan.py
  - src/py/vertebra/extensions/litestar/_responses.py
  - src/py/vertebra/extensions/litestar/fastpath.py
  - src/py/vertebra/extensions/litestar/offload.py
  - src/py/vertebra/extensions/litestar/plugin.py
  - src/py/vertebra/extensions/litestar/store.py
  - src/py/vertebra/extensions/litestar/queues/backend.py
  - src/py/vertebra/extensions/litestar/queues/shm_backend.py
  - src/py/vertebra/extensions/litestar/queues/_time.py
  - src/py/vertebra/extensions/litestar/security/ingress.py
  - src/py/vertebra/extensions/litestar/security/jwt.py
tests:
  - src/py/tests/unit/extensions/litestar/test_fastpath.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/litestar/test_queues.py
  - src/py/tests/unit/extensions/litestar/test_security.py
estimated_loc: 420
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch06-spec
    resource: ../spec.md
    title: "Chapter 06 specification"
  - id: litestar-plan
    resource: repo:src/py/vertebra/extensions/litestar/_direct_plan.py
    title: "Litestar direct signature plan execution and uncached concurrency import"
  - id: litestar-fastpath
    resource: repo:src/py/vertebra/extensions/litestar/fastpath.py
    title: "Litestar direct handler AsyncExitStack and close_scope_upload_files overhead"
  - id: litestar-queues
    resource: repo:src/py/vertebra/extensions/litestar/queues/backend.py
    title: "Litestar queues backend record conversion and duplication"
tags:
  - litestar
  - fastpath
  - performance
  - debloat
---

# ch06:t02 — Litestar Fastpath & Extension Consolidation

## Objective & Scope Boundary

Eliminate hot-path overhead in Litestar direct plans and fastpath dispatch while trimming `1,000-1,300` duplicated LOC across `extensions/litestar/` (especially `queues/{backend,shm_backend}.py`, `store.py`, `offload.py`, and `security/`), preserving every public export and Litestar v2/v3 compatibility[^ch06-spec].

## Bounded Read Manifest

- `src/py/vertebra/extensions/litestar/{_direct_plan,_responses,fastpath,offload,plugin,store}.py`
- `src/py/vertebra/extensions/litestar/queues/{backend,shm_backend,_time}.py`
- `src/py/vertebra/extensions/litestar/security/{ingress,jwt}.py`

## Contracts & Edge Cases

1. **Cached concurrency executor (`_direct_plan.py`)**: Cache `import_optional("litestar.concurrency")` and its `get_asyncio_executor` callable once with an unresolved sentinel so `_run_litestar_sync` never calls `import_optional` per request[^litestar-plan].
2. **Plain JSON priority (`_direct_plan.py`)**: In `execute_direct_signature_plan`, check `type(out) in _PLAIN_JSON_TYPES` (`dict`, `list`, `int`, `float`, `bool`) and `isinstance(out, msgspec.Struct)` BEFORE calling `serialize_fastpath_special_result` or inspecting `type(out).__module__.startswith("litestar.response")`[^litestar-plan]. Preserve `HEAD` `Content-Length` handling and custom `response_encoder` paths.
3. **Skip unused `AsyncExitStack` & upload cleanup (`fastpath.py`, `_responses.py`)**: In `dispatch_handler_direct`, only instantiate `contextlib.AsyncExitStack()` when `compiled.has_injection_setup` is `True`[^litestar-fastpath]. Only await `close_scope_upload_files(scope)` in `finally:` when `scope` holds an active Litestar connection state containing upload files (check `state.get("_ls_connection_state")` synchronously first).
4. **Litestar module debloat (`-1,000` to `-1,300` LOC)**: Factor shared record mapping, filtering, pagination, and heartbeat/lease utilities between `queues/backend.py` and `queues/shm_backend.py`[^litestar-queues], and consolidate repeated header/config/store/security helper boilerplate without altering any public `__all__` symbol or signature.

## Test Matrix

| Scenario | Assertion |
|---|---|
| Sync Litestar handler with `sync_to_thread=True` | `import_optional("litestar.concurrency")` called at most once across repeated dispatches |
| Direct signature plan returning `dict` / `list` / `msgspec.Struct` vs `litestar.Response` | Plain JSON returns identical status/headers/bytes without special-result scan; `HEAD` emits `Content-Length` and empty body |
| `dispatch_handler_direct` with `has_injection_setup=False` and no multipart uploads | Skips `AsyncExitStack` and skips `close_scope_upload_files`; still closes upload files when present |
| `StoreQueueBackend` and `SharedQueueBackend` CRUD/claim/heartbeat/list | Existing queue, plugin, and security suites pass with zero public API regressions |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/litestar
uv run --no-sync mypy src/py/vertebra/extensions/litestar/_direct_plan.py src/py/vertebra/extensions/litestar/fastpath.py src/py/vertebra/extensions/litestar/queues/backend.py
uv run --no-sync pytest src/py/tests/unit/extensions/litestar/test_fastpath.py src/py/tests/unit/extensions/litestar/test_plugin.py src/py/tests/unit/extensions/litestar/test_queues.py src/py/tests/unit/extensions/litestar/test_security.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_run_litestar_sync` caches `litestar.concurrency.get_asyncio_executor`.
- [ ] Plain JSON responses bypass `serialize_fastpath_special_result` and module-prefix checks.
- [ ] `dispatch_handler_direct` skips `AsyncExitStack` and `close_scope_upload_files` when unused.
- [ ] Net LOC in `extensions/litestar/` drops by `1,000-1,300` lines with all targeted Litestar unit tests passing.

[^ch06-spec]: `../spec.md`
[^litestar-plan]: `src/py/vertebra/extensions/litestar/_direct_plan.py`
[^litestar-fastpath]: `src/py/vertebra/extensions/litestar/fastpath.py`
[^litestar-queues]: `src/py/vertebra/extensions/litestar/queues/backend.py`
