---
type: Task
id: "ch06-host-frameworks:t01"
chapter_id: ch06-host-frameworks
title: "Remove unreachable ASGI scope guards"
description: "Delete the hasattr(scope, 'get') ternaries on per-request ASGI paths and collapse repeated CORS narrowing in the FastAPI and Starlette offload middlewares."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/litestar/fastpath.py::FastPath.dispatch"
  - "src/py/vertebra/extensions/starlette/fastpath.py::FastPath.dispatch"
  - "src/py/vertebra/extensions/starlette/fastpath.py::dispatch_handler_direct"
  - "src/py/vertebra/server/_fastpath.py::wrap_asgi_fastpath"
  - "src/py/vertebra/extensions/fastapi/plugin.py::FastAPIOffloadMiddleware.__call__"
  - "src/py/vertebra/extensions/starlette/plugin.py::StarletteOffloadMiddleware.__call__"
  - "src/py/vertebra/_vertebra.pyi::AsgiScope"
files:
  - src/py/vertebra/extensions/litestar/fastpath.py
  - src/py/vertebra/extensions/django/fastpath.py
  - src/py/vertebra/extensions/flask/fastpath.py
  - src/py/vertebra/extensions/fastapi/fastpath.py
  - src/py/vertebra/extensions/fastapi/plugin.py
  - src/py/vertebra/extensions/starlette/fastpath.py
  - src/py/vertebra/extensions/starlette/plugin.py
tests:
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_django_plugin.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: eb936650
last_reviewed_commit: null
verification_evidence: "host_fastpath_dispatch 22.0k ops/s (-1.7% median), 297 passed, 0 hasattr(scope, get) outside ingress.py"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: eb936650
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - over-check
  - hot-path
  - asgi
---

# Remove unreachable ASGI scope guards

## Objective & Scope Boundary

Delete every `scope.get(...) if hasattr(scope, "get") else scope[...]` ternary in the listed files and keep the `scope.get(...)` arm [^scout]. Both `dict` and native `AsgiScope` define `get`, so the `else` arm never runs (scout finding 1, class `equivalent`).

Collapse the repeated `cors_active and plan is not None and plan.cors is not None` checks in `FastAPIOffloadMiddleware.__call__` into one local `cors_spec` computed once per request. Replace the two `assert start_message is not None` lines in `StarletteOffloadMiddleware.__call__` by narrowing `start_message` once where it is first set (scout finding 12). Eliminate the redundant triple `method.upper()` on the Starlette fastpath (`starlette/fastpath.py:163,247-248`, where `server/_fastpath.py:238` already normalizes the wrapper path): normalize once in `FastPath.dispatch` with an `isupper()` fast check and pass `method` into `dispatch_handler_direct` (keeping an optional default for direct callers).

Out of scope: guards on host `app`, `handler`, `route`, and `state` objects. Those stay on the chapter keep list.

## Bounded Read Manifest

- `litestar/fastpath.py::FastPath.dispatch`, `dispatch_handler_direct`, `_execute_direct_signature_plan`, `_close_scope_upload_files`, and the header read near `_can_pathsend_file_response`.
- `django/fastpath.py::FastPath.dispatch_async`.
- `flask/fastpath.py::FastPath.dispatch_async`.
- `fastapi/fastpath.py::FastPath.dispatch` and `dispatch_handler_direct`.
- `fastapi/plugin.py::FastAPIOffloadMiddleware.__call__`.
- `starlette/fastpath.py::FastPath.dispatch` (`:163`) and `dispatch_handler_direct` (`:247-248`) — plus `server/_fastpath.py:238` (read-only context showing the wrapper already normalizes `method`).
- `starlette/plugin.py::StarletteOffloadMiddleware.__call__`.
- `src/py/vertebra/_vertebra.pyi::AsgiScope` (confirms `get`).
- Find every site with `git grep -n 'hasattr(scope, "get")' -- src/py/vertebra/extensions`.

## Contracts & Edge Cases

- `litestar/fastpath.py::_close_scope_upload_files` starts with `if not hasattr(scope, "get"): return`. Delete that early return.
- `fastapi/plugin.py` reads `raw_headers = scope.get("headers") if hasattr(scope, "get") else None`. It becomes `scope.get("headers")`.
- The `hasattr(scope, "get")` term inside the `fastpath is not None and hasattr(scope, "get")` condition is dropped; the `fastpath is not None` term stays.
- `litestar/fastpath.py::FastPath.dispatch` checks `self._app is None and hasattr(scope, "get")`. Keep only `self._app is None`.
- `litestar/security/ingress.py` scope check stays: that scope comes from user code in a security hook.
- `starlette/fastpath.py:163,247-248`: avoid unconditional `str(...).upper()` in `FastPath.dispatch` (use `raw_method if isinstance(raw_method, str) and raw_method.isupper() else str(raw_method).upper()`) and pass `method` as an optional keyword into `dispatch_handler_direct` so `dispatch_handler_direct` skips re-reading and re-uppercasing `scope["method"]` on every request.
- Test doubles that pass a non-mapping scope get rewritten to a `dict` scope. Do not keep a guard for a test.
- Hot path: Run `make bench-micro` before the first edit and after the last edit, and record the `host_fastpath_dispatch` result (Starlette `FastPath.dispatch`, added by `ch01-server-runtime:t20`) in `verification_evidence`. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the measurement.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Litestar direct dispatch with `dict` scope | `test_litestar_direct_fastpath.py` | Passes unchanged |
| Starlette and FastAPI offload CORS preflight and simple request | `test_starlette_plugin.py`, `test_fastapi_plugin.py` | Passes unchanged |
| Flask and Django ASGI `dispatch_async` | `test_flask_plugin.py`, `test_django_plugin.py` | Passes unchanged |
| Any test building a non-mapping scope | same files | Rewritten to a `dict` scope |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_litestar_direct_fastpath.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_django_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

`git grep -n 'hasattr(scope, "get")' -- src/py/vertebra/extensions` returns only `litestar/security/ingress.py`.

## Acceptance Criteria

- No `hasattr(scope, "get")` remains in the seven listed files.
- `starlette/fastpath.py` normalizes `method` at most once per dispatched request (no redundant `method.upper()` across `dispatch` and `dispatch_handler_direct`).
- `FastAPIOffloadMiddleware.__call__` evaluates the CORS condition once per request.
- `StarletteOffloadMiddleware.__call__` has no `assert` statements.
- `make bench-micro` shows no regression.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
