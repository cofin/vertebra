---
type: Task
id: "ch06-host-frameworks:t23"
chapter_id: ch06-host-frameworks
title: "Remove host-not-installed stand-in classes"
description: "Delete the stand-in classes and SimpleNamespace routes that emulate a missing host framework inside its own extension, so use without the host raises MissingDependencyError."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch06-host-frameworks:t03"
  - "ch06-host-frameworks:t07"
  - "ch06-host-frameworks:t21"
  - "ch06-host-frameworks:t22"
  - "ch06-host-frameworks:t27"
read_set:
  - "src/py/vertebra/extensions/_web/host_bind.py"
  - "src/py/vertebra/extensions/litestar/fastpath.py::_load_litestar_fastpath_types"
  - "src/py/vertebra/extensions/fastapi/responses.py"
  - "src/py/vertebra/extensions/flask/sessions.py"
  - "src/py/vertebra/extensions/flask/json_provider.py"
  - "src/py/vertebra/extensions/_web/fastpath_base.py::_build_buffered_response_types"
  - "src/py/vertebra/extensions/_web/fastpath_base.py::FallbackStarletteRequest"
  - "src/py/vertebra/extensions/fastapi/plugin.py::_mount_health_endpoint"
  - "src/py/vertebra/extensions/_web/docs.py::mount_starlette_docs_routes"
  - "src/py/vertebra/extensions/litestar/plugin.py::_load_litestar_get"
files:
  - src/py/vertebra/extensions/litestar/fastpath.py
  - src/py/vertebra/extensions/fastapi/responses.py
  - src/py/vertebra/extensions/flask/sessions.py
  - src/py/vertebra/extensions/flask/json_provider.py
  - src/py/vertebra/extensions/_web/fastpath_base.py
  - src/py/vertebra/extensions/fastapi/plugin.py
  - src/py/vertebra/extensions/_web/docs.py
  - src/py/vertebra/extensions/litestar/plugin.py
  - src/py/vertebra/extensions/starlette/fastpath.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
estimated_loc: 450
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: a9085be2
last_reviewed_commit: null
verification_evidence: "PA-15 stand-in classes and SimpleNamespace fallback routes removed, host-blocked import + first-use MissingDependencyError verified, 437 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: a9085be2
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - fallback
  - public-api
  - pa-15
---

# Remove host-not-installed stand-in classes

## Objective & Scope Boundary

Implements register row PA-15 (scout finding 9, class `behavior_change`, public) [^scout] [^root-spec]. Each extension stops emulating its own host when the host is missing. Module import stays clean without the host; first use raises `MissingDependencyError` through `ensure_module`.

Delete and convert to lazy host binding:

- `litestar/fastpath.py::_FallbackScopeState`, `_FallbackASGIResponse`, and the fallback arm of `_load_litestar_fastpath_types`. Bind `ASGIResponse` and `ScopeState` lazily from Litestar.
- `fastapi/responses.py:242-244`: delete `_FallbackJSONResponse` and convert `MsgspecJSONResponse` from eager `_FallbackJSONResponse` subclassing to `_web/host_bind.py` lazy binding so module import stays clean when FastAPI is absent.
- `flask/json_provider.py:93-95`: delete `_FallbackJSONProvider` and convert from eager `_FallbackJSONProvider` subclassing to `_web/host_bind.py` lazy binding so module import stays clean when Flask is absent.
- `flask/sessions.py:140-143,383`: delete `_FallbackSessionMixin` and `_FallbackSessionInterface` and convert both classes from eager `_Fallback*` subclassing to `_web/host_bind.py` lazy binding so module import stays clean when Flask is absent.
- `_web/fastpath_base.py::_build_buffered_response_types`: guard the `vertebra.extensions.fastapi.responses` lookup with `if fastapi_mod is not None:` (matching the existing `if starlette_mod is not None:` guard) so importing `_web/fastpath_base.py` when FastAPI is absent never triggers lazy `MsgspecJSONResponse` binding and never raises `MissingDependencyError` during import/startup.
- `_web/fastpath_base.py::FallbackStarletteRequest` and its `__all__` entry; `get_starlette_request_cls` returns `starlette.requests.Request` through `ensure_module`.
- The `SimpleNamespace` route branches in `fastapi/plugin.py::_mount_health_endpoint` and `_web/docs.py::mount_starlette_docs_routes` (path from t20).
- `litestar/plugin.py::_load_litestar_get` fallback `fallback_get`.

## Bounded Read Manifest

- Each symbol in the objective, located by name (t17 and t20 may have moved them to new private modules).
- Host-blocked import tests: search `test_litestar_plugin.py`, `test_starlette_plugin.py`, and `test_fastapi_plugin.py` for `MissingDependencyError` and blocked-import subprocess helpers.
- `fastapi/responses.py::_RawHeadersView` (check whether only the stand-in uses it).

## Contracts & Edge Cases

- Keep `import_optional` at module import (keep list). Tests that import each extension (and `_web/fastpath_base.py`) with FastAPI, Flask, Starlette, or Litestar blocked must still pass without raising `MissingDependencyError` at import time.
- Use `_web/host_bind.py` for lazy host-base binding in `fastapi/responses.py`, `flask/json_provider.py`, and `flask/sessions.py` so each public class resolves lazily on first access and raises `MissingDependencyError` only when used without the host.
- Tests that exercised a stand-in's behavior are deleted or rewritten to assert `MissingDependencyError` on first use.
- Delete `_RawHeadersView` only if the stand-in was its only user.
- Add one `CHANGELOG.md` entry under the unreleased section naming PA-15.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Import each extension with its host blocked | host plugin tests | Import succeeds |
| Use a bound class with its host blocked | host plugin tests | Raises `MissingDependencyError` (write first, fails before the cut) |
| Normal use with host installed | all listed files | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_plugin.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/server/test_litestar_direct_fastpath.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

`git grep -n '_Fallback\|FallbackStarletteRequest\|fallback_get' -- src/py/vertebra/extensions` returns nothing.

## Acceptance Criteria

- No stand-in classes or `SimpleNamespace` routes remain in the listed modules.
- Host-blocked import tests pass.
- `CHANGELOG.md` names the change.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
