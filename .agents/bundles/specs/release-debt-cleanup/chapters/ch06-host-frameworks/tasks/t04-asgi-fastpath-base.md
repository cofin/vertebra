---
type: Task
id: "ch06-host-frameworks:t04"
chapter_id: ch06-host-frameworks
title: "Share one ASGI FastPath skeleton"
description: "Move the repeated FastPath constructor, properties, from_app, bind_app, and wrap_asgi from the Litestar, Starlette, and FastAPI fastpaths into one base class in _web/fastpath_base.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t02"
  - "ch06-host-frameworks:t03"
read_set:
  - "src/py/vertebra/extensions/starlette/fastpath.py::FastPath"
  - "src/py/vertebra/extensions/fastapi/fastpath.py::FastPath"
  - "src/py/vertebra/extensions/litestar/fastpath.py::FastPath"
  - "src/py/vertebra/extensions/_web/fastpath_base.py"
files:
  - src/py/vertebra/extensions/_web/fastpath_base.py
  - src/py/vertebra/extensions/starlette/fastpath.py
  - src/py/vertebra/extensions/fastapi/fastpath.py
  - src/py/vertebra/extensions/litestar/fastpath.py
tests:
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: 100d4dd6
last_reviewed_commit: null
verification_evidence: "AsgiFastPathBase shared across Starlette/FastAPI/Litestar + cached _app_router, host_fastpath_dispatch 22.0k ops/s (-2.6% median), 189 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: 100d4dd6
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - duplication
  - hot-path
  - asgi
---

# Share one ASGI FastPath skeleton

## Objective & Scope Boundary

The three ASGI `FastPath` classes repeat about 110 lines each (scout finding 4, class `equivalent`) [^scout]. Add `AsgiFastPathBase` to `_web/fastpath_base.py` holding `__slots__`, `__init__` (including the app-as-first-argument detection), `router_table`, `compiled_routes`, `from_app`, `bind_app`, and `wrap_asgi`.

Each host `FastPath` subclasses it and supplies two class-level hooks: route extraction and route compilation. Starlette keeps `sync_to_thread=False` as its default and FastAPI keeps `True`; Litestar has no `sync_to_thread` argument today and keeps that signature.

Out of scope: the body of each `dispatch` method, which differs per host.

## Bounded Read Manifest

- `starlette/fastpath.py::FastPath` (`:178-183` router lookup in `dispatch`) and `_compile_routes_from_table`.
- `fastapi/fastpath.py::FastPath` and `_compile_routes_from_table`.
- `litestar/fastpath.py::FastPath` and `_compile_routes_from_table`.
- `_web/fastpath_base.py` (current helpers and `__all__`).

## Contracts & Edge Cases

- `FastPath` stays the public class name in each host module and each host `__all__`.
- Shared code must not add a call frame inside `dispatch`. If the `dispatch` preamble can only be shared through an extra call, keep it inline per host and note that in `verification_evidence`.
- Cache `self._app_router = getattr(app, "router", None)` in `__init__` and `bind_app` (stored in a `__slots__` attribute on Starlette `FastPath`) so `starlette/fastpath.py:180` reads `self._app_router` directly instead of calling `getattr(self._app, "router", None)` on every request.
- `_web/fastpath_base.py` must not import any host extension module. Hooks are class attributes set by the subclass.
- `from_app` on Litestar keeps `(app, *, mount_prefix="")`; Starlette and FastAPI keep their `sync_to_thread` keyword and default.
- Hot path: Run `make bench-micro` before the first edit and after the last edit, and record the `host_fastpath_dispatch` result (Starlette `FastPath.dispatch`, added by `ch01-server-runtime:t20`) in `verification_evidence`. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the measurement.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| `FastPath(app)` with an app as first argument | each host plugin test | Binds the app and extracts routes |
| `FastPath.from_app` defaults | `test_starlette_plugin.py`, `test_fastapi_plugin.py` | Same `sync_to_thread` default as before |
| `bind_app` refresh with new routes | `test_litestar_plugin.py` | Recompiles routes |
| Direct dispatch | `test_litestar_direct_fastpath.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_litestar_direct_fastpath.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_litestar_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `__init__`, `bind_app`, `from_app`, and the two properties exist once, in `AsgiFastPathBase`.
- `starlette/fastpath.py::FastPath.dispatch` reads cached `self._app_router` instead of per-request `getattr(self._app, "router", None)`.
- Each host module still exports `FastPath`.
- `make bench-micro` shows no regression.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
