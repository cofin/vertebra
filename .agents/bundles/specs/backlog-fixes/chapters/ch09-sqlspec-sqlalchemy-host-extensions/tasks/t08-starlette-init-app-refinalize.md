---
type: Task
id: "ch09:t08"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Re-finalize Starlette routes and middleware on VertebraPlugin.init_app (#505)"
description: "Update Starlette VertebraPlugin.init_app so repeated invocations re-finalize compiled routes, fastpath dispatcher, and offload plan without duplicating middleware or mounted routes."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/starlette/plugin.py:324-404"
  - "src/py/tests/unit/extensions/starlette/test_plugin.py:850-980"
files:
  - src/py/vertebra/extensions/starlette/plugin.py
tests:
  - src/py/tests/unit/extensions/starlette/test_plugin.py
estimated_loc: 65
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: starlette-plugin
    resource: "repo:src/py/vertebra/extensions/starlette/plugin.py::VertebraPlugin"
    title: "Starlette VertebraPlugin init_app and finalize lifecycle"
tags:
  - starlette
  - plugin
  - fastpath
completed_at: 2026-12-17T00:09:04Z
blocked_reason: null
---

# Task ch09:t08 — Re-finalize Starlette routes and middleware on VertebraPlugin.init_app (#505)

## Objective & Scope Boundary

Update `VertebraPlugin.init_app(app)` in `src/py/vertebra/extensions/starlette/plugin.py`[^starlette-plugin] so calling `init_app(app)` again after additional routes, mounts, or middleware are added re-finalizes `offload_plan`, `router_table`, `compiled_routes`, and `DirectRouteDispatcher` without duplicating lifespan wrappers, ASGI middleware, health, docs, or MCP routes. Covers GitHub issue `#505` only.

## Bounded Read Manifest

- `src/py/vertebra/extensions/starlette/plugin.py:324-404` (`init_app`, `ensure_finalized`, `_finalize`)
- `src/py/tests/unit/extensions/starlette/test_plugin.py:850-980`

## Contracts & Edge Cases

- In `VertebraPlugin.init_app(app)`:
  - When `get_state_item(state, "_vertebra_initialized")` is truthy, still update `vertebra_config` / `vertebra_plugin` on `state`, ensure `_wrap_lifespan` and `_attach_middleware` (both idempotently guarded) stay intact, reset `self._finalized_app = None`, and call `self._finalize(app, state, strip_python_middleware=self._python_middleware_stripped)` so newly registered routes, mounts, or middleware are compiled into `_router_table`, `_compiled_routes`, `_offload_plan`, and `_fastpath`.
  - Keep health, OpenAPI docs, and MCP route mounting guarded so re-invoking `init_app(app)` never registers duplicate routes.
  - Ensure `ensure_finalized(app)` continues to re-run `_finalize` once when entering lifespan or re-finalizing after `init_app`.

## Test Matrix

- Extend `src/py/tests/unit/extensions/starlette/test_plugin.py` with tests adding routes and middleware to a `Starlette` app after the initial `VertebraPlugin(app)` / `plugin.init_app(app)`, calling `plugin.init_app(app)` again, and verifying:
  - New routes appear in `plugin.router_table` and dispatch cleanly through `TestClient` / `DirectRouteDispatcher`.
  - `StarletteOffloadMiddleware` and lifespan wrappers are attached only once (no duplicate middleware entries or duplicate `/health` routes).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/starlette/plugin.py src/py/tests/unit/extensions/starlette/test_plugin.py && uv run --no-sync mypy src/py/vertebra/extensions/starlette/plugin.py && uv run --no-sync pytest src/py/tests/unit/extensions/starlette/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- Issue `#505` criteria pass: routes and middleware added before a subsequent `init_app` call are compiled and dispatched properly without duplicate wrapping.
- `ruff`, `mypy`, and `test_plugin.py` pass with zero errors.
