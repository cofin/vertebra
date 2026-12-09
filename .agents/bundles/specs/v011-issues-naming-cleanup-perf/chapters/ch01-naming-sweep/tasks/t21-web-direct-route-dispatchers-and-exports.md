---
type: Task
id: "ch01-naming-sweep:t21"
chapter_id: ch01-naming-sweep
title: "Execute atomic FastPath to DirectRouteDispatcher sweep across all 5 frameworks and test_exports"
description: "Rename FastPath, AsgiFastPathBase, WsgiFastPathBase, FastPathProvider, _LazyFastPathProvider, and DirectPlan atomically across server/_fastpath_core, extensions/_web, all 5 framework adapters, microbenchmarks, and test_exports.py."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t19"
  - "ch01-naming-sweep:t20"
read_set:
  - "src/py/vertebra/server/_fastpath_core.py:208-235"
  - "src/py/vertebra/server/_fastpath_core.py:520-550"
  - "src/py/vertebra/extensions/_web/fastpath_base.py:1-135"
  - "src/py/vertebra/extensions/_web/wsgi_fastpath.py:1-75"
  - "src/py/vertebra/extensions/litestar/_direct_plan.py:1-55"
  - "src/py/vertebra/extensions/litestar/fastpath.py:50-125"
  - "src/py/vertebra/extensions/fastapi/fastpath.py:60-175"
  - "src/py/vertebra/extensions/starlette/fastpath.py:40-85"
  - "src/py/vertebra/extensions/django/fastpath.py:25-120"
  - "src/py/vertebra/extensions/flask/fastpath.py:20-75"
  - "tools/benchmarks/micro.py:20-35"
  - "tools/benchmarks/micro.py:495-530"
  - "src/py/tests/unit/extensions/alchemy/test_exports.py:110-200"
  - "src/py/tests/unit/extensions/alchemy/test_exports.py:670-775"
  - "src/py/tests/unit/extensions/alchemy/test_exports.py:920-960"
files:
  - src/py/vertebra/server/_fastpath_core.py
  - src/py/vertebra/server/_fastpath.py
  - src/py/vertebra/server/_mounts.py
  - src/py/vertebra/server/_asgi/_runner.py
  - src/py/vertebra/server/_wsgi/_adapter.py
  - src/py/vertebra/extensions/_web/fastpath_base.py
  - src/py/vertebra/extensions/_web/wsgi_fastpath.py
  - src/py/vertebra/extensions/django/__init__.py
  - src/py/vertebra/extensions/django/fastpath.py
  - src/py/vertebra/extensions/django/plugin.py
  - src/py/vertebra/extensions/fastapi/__init__.py
  - src/py/vertebra/extensions/fastapi/fastpath.py
  - src/py/vertebra/extensions/fastapi/plugin.py
  - src/py/vertebra/extensions/flask/__init__.py
  - src/py/vertebra/extensions/flask/config.py
  - src/py/vertebra/extensions/flask/fastpath.py
  - src/py/vertebra/extensions/flask/plugin.py
  - src/py/vertebra/extensions/litestar/__init__.py
  - src/py/vertebra/extensions/litestar/_direct_plan.py
  - src/py/vertebra/extensions/litestar/fastpath.py
  - src/py/vertebra/extensions/litestar/plugin.py
  - src/py/vertebra/extensions/starlette/__init__.py
  - src/py/vertebra/extensions/starlette/config.py
  - src/py/vertebra/extensions/starlette/fastpath.py
  - src/py/vertebra/extensions/starlette/plugin.py
  - src/py/vertebra/storage/_streaming.py
  - src/py/vertebra/agent/mcp/routes.py
  - tools/benchmarks/micro.py
tests:
  - src/py/tests/unit/extensions/alchemy/test_exports.py
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/flask/test_plugin.py
  - src/py/tests/unit/extensions/litestar/test_fastpath.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
  - src/py/tests/unit/server/test_zero_copy_buffer.py
  - src/py/tests/unit/tools/test_benchmarks_cli.py
estimated_loc: 230
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-fastpath-core
    resource: src/py/vertebra/server/_fastpath_core.py
    title: "Dynamic route-dispatcher discovery and provider registry"
  - id: src-web-base
    resource: src/py/vertebra/extensions/_web/fastpath_base.py
    title: "Shared ASGI direct-route dispatcher base"
  - id: src-exports-test
    resource: src/py/tests/unit/extensions/alchemy/test_exports.py
    title: "Cross-extension canonical public export test"
tags:
  - naming
  - python
  - dispatch
  - extensions
completed_at: 2026-12-09T20:36:41Z
blocked_reason: null
---

# Task t21 — Execute atomic FastPath to DirectRouteDispatcher sweep across all 5 frameworks and test_exports

## Objective & Scope Boundary

Execute the atomic `FastPath` -> `DirectRouteDispatcher` rename across `server/_fastpath_core.py` [^src-fastpath-core], shared ASGI/WSGI bases [^src-web-base], all five framework extensions (`litestar`, `django`, `fastapi`, `flask`, `starlette`), `tools/benchmarks/micro.py`, and all fastpath tests including `test_exports.py` [^src-exports-test] with zero aliases. Keep module filenames (`fastpath.py`, `_fastpath_core.py`) unchanged in this chapter.

## Bounded Read Manifest

- `src/py/vertebra/server/_fastpath_core.py:208-235` and `520-550` — `FastPathProvider`, `_LazyFastPathProvider`, and `mod.FastPath.from_app(...)` reflection call at line `542`.
- `src/py/vertebra/extensions/_web/{fastpath_base,wsgi_fastpath}.py` — `AsgiFastPathBase`, `WsgiFastPathBase`, and `NotImplementedError` strings at `fastpath_base.py:121,127`.
- `src/py/vertebra/extensions/litestar/_direct_plan.py:1-55` — `DirectPlan`.
- `src/py/vertebra/extensions/{django,fastapi,flask,litestar,starlette}/{__init__,fastpath,plugin}.py` — `class FastPath` definitions, plugin attachments, and lazy exports.
- `tools/benchmarks/micro.py:20-35,495-530` and `src/py/tests/unit/tools/test_benchmarks_cli.py:20-30` — Starlette dispatcher import and benchmark.
- `src/py/tests/unit/extensions/alchemy/test_exports.py:110-200,670-775,920-960` — cross-extension export assertions for `DirectRouteDispatcher`, `SyncSessionBroker`, `AsyncSessionBroker`, `SyncBrokerTransport`, `AsyncBrokerTransport`, `SchemaServiceMixin`, `JSONResponse`, and `JSONProvider`.

## Contracts & Edge Cases

- Rename all 6 dispatch classes with zero aliases:
  - `FastPath` (all 5 frameworks) -> `DirectRouteDispatcher`
  - `AsgiFastPathBase` -> `AsgiDirectRouteBase` (update error strings at `fastpath_base.py:121,127`)
  - `WsgiFastPathBase` -> `WsgiDirectRouteBase`
  - `FastPathProvider` -> `RouteDispatchProvider`
  - `_LazyFastPathProvider` -> `_LazyRouteDispatchProvider`
  - `DirectPlan` -> `CompiledHandlerPlan`
- Critical dynamic lookup in `src/py/vertebra/server/_fastpath_core.py:542`: change `mod.FastPath.from_app(app, mount_prefix=mount_prefix)` to `mod.DirectRouteDispatcher.from_app(app, mount_prefix=mount_prefix)` in lockstep with all five `fastpath.py` modules.
- Update `src/py/tests/unit/extensions/alchemy/test_exports.py` to assert all finalized clean-break public exports (`SyncSessionBroker`, `AsyncSessionBroker`, `SyncBrokerTransport`, `AsyncBrokerTransport`, `SchemaServiceMixin`, `DirectRouteDispatcher`, `JSONResponse`, `JSONProvider`).
- Update docstrings referencing `FastPath` in `server/{_fastpath,_mounts,_asgi/_runner,_wsgi/_adapter}.py`, `storage/_streaming.py`, `agent/mcp/routes.py`, `flask/config.py`, and `starlette/config.py`.
- Keep internal attachment attribute `__vertebra_fastpath__` unchanged (it is an internal dunder attribute, not a public class).

## Test Matrix

- Fastpath tests across Litestar, Django, FastAPI, Flask, Starlette, SQLSpec storage, server zero-copy buffer, benchmarks CLI, and `test_exports.py`.
- Ruff and Mypy checks across `server/`, `extensions/`, and `tools/benchmarks/micro.py`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_exports.py src/py/tests/unit/extensions/litestar/test_fastpath.py src/py/tests/unit/extensions/django/test_plugin.py src/py/tests/unit/extensions/fastapi/test_plugin.py src/py/tests/unit/extensions/flask/test_plugin.py src/py/tests/unit/extensions/starlette/test_plugin.py src/py/tests/unit/extensions/sqlspec/test_storage.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server/ src/py/vertebra/extensions/ tools/benchmarks/micro.py
```

## Acceptance Criteria

- Zero occurrences of `FastPath`, `AsgiFastPathBase`, `WsgiFastPathBase`, `FastPathProvider`, `_LazyFastPathProvider`, or `DirectPlan` remain in owned modules or tests.
- `test_exports.py` passes verifying all canonical clean-break exports across extensions.
- All verification commands exit `0`.

[^src-fastpath-core]: `src/py/vertebra/server/_fastpath_core.py` — Dynamic route-dispatcher discovery and provider registry.
[^src-web-base]: `src/py/vertebra/extensions/_web/fastpath_base.py` — Shared ASGI direct-route dispatcher base.
[^src-exports-test]: `src/py/tests/unit/extensions/alchemy/test_exports.py` — Cross-extension canonical public export test.
