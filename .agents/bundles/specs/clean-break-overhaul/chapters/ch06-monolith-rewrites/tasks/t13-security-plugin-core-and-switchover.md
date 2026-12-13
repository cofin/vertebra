---
type: Task
id: "ch06:t13"
chapter_id: ch06-monolith-rewrites
title: "Extract framework/security/_plugin/{core,__init__}.py, switch callers, and delete plugin.py + _token_endpoints.py"
description: "Create SecurityPlugin in framework/security/_plugin/core.py, wire _plugin/__init__.py without importing token_routes, update security/__init__.py and callers, and delete plugin.py and _token_endpoints.py."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t11"
  - "ch06:t19"
read_set:
  - "src/py/vertebra/framework/security/plugin.py:96-745"
  - "src/py/vertebra/framework/security/plugin.py:816-1408"
  - "src/py/vertebra/framework/security/__init__.py:130-140"
  - "src/py/vertebra/framework/security/__init__.py:495-505"
  - "src/py/vertebra/server/_websocket_routes.py:25-36"
  - "src/py/tests/unit/framework/security/test_plugin.py:985-1012"
files:
  - src/py/vertebra/framework/security/_plugin/core.py
  - src/py/vertebra/framework/security/_plugin/__init__.py
  - src/py/vertebra/framework/security/__init__.py
  - src/py/vertebra/framework/app/routing.py
  - src/py/vertebra/server/_websocket_routes.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/framework/security/_token_endpoints.py
tests:
  - src/py/tests/unit/framework/security/test_plugin.py
  - src/py/tests/unit/framework/security/test_token_endpoints.py
  - src/py/tests/unit/framework/test_websocket_routes.py
  - src/py/tests/unit/server/test_websocket_route_security.py
  - src/py/tests/unit/server/test_websocket_seeds.py
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: security-plugin
    resource: "repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin"
    title: "Security plugin monolith slated for deletion"
tags:
  - refactoring
  - python
  - security
  - clean-break
---

# Task ch06:t13 — Extract framework/security/_plugin/{core,__init__}.py, switch callers, and delete plugin.py + _token_endpoints.py

## Objective & Scope Boundary

Finish splitting `framework/security/plugin.py` into `framework/security/_plugin/` by authoring `core.py` and `__init__.py`, updating `framework/security/__init__.py`, `framework/app/routing.py`, `server/_websocket_routes.py`, and the 4 test files, and deleting `plugin.py` and `_token_endpoints.py` with zero compatibility shims (`PY-07`)[^security-plugin].

## Bounded Read Manifest

- `src/py/vertebra/framework/security/plugin.py:96-745` and `:816-1408` — `SecurityPlugin` `__slots__`, `__init__`, properties, `on_app_init`, `receive_route`, guard builders, context providers, cookie/fingerprint helpers, and DI aliases.
- `src/py/vertebra/framework/security/__init__.py:130-140` and `:495-505` — `_EXPORT_MAP` entries for `SecurityPlugin` and `collect_guard_security_keys`.
- `src/py/vertebra/server/_websocket_routes.py:25-36` — import of `_SECURITY_CONTEXT_STATE_KEY` and `SecurityPlugin`.
- `src/py/tests/unit/framework/security/test_plugin.py:985-1012` — subprocess lazy-import isolation probe.

## Contracts & Edge Cases

- `src/py/vertebra/framework/security/_plugin/core.py`:
  - Define `_SECURITY_CONTEXT_STATE_KEY` and `SecurityPlugin(InitPlugin, ReceiveRoutePlugin, CLIPlugin)` with explicit `__slots__`, delegating mechanism evaluation to `mechanisms.py`, CLI registration to `cli.py`, and token-route validation/registration lazily via `ensure_module("vertebra.framework.security._plugin.token_routes")`.
- `src/py/vertebra/framework/security/_plugin/__init__.py`:
  - Export `SecurityPlugin`, `collect_guard_security_keys`, and `_SECURITY_CONTEXT_STATE_KEY` with `__all__ = ("SecurityPlugin", "collect_guard_security_keys")`.
  - Never import `token_routes` in `__init__.py` or at top level of `core.py`.
- Update `src/py/vertebra/framework/security/__init__.py` (`TYPE_CHECKING` and `_EXPORT_MAP`) to point `SecurityPlugin` and `collect_guard_security_keys` to `vertebra.framework.security._plugin`.
- Update `src/py/vertebra/framework/app/routing.py` and `src/py/vertebra/server/_websocket_routes.py` to import `_SECURITY_CONTEXT_STATE_KEY` (and `SecurityPlugin`) from `vertebra.framework.security._plugin` (or `SecurityPlugin` from `vertebra.framework.security`).
- Update `src/py/tests/unit/framework/security/test_plugin.py:996-1000` subprocess lazy-import probe to import `vertebra.framework.security._plugin` and assert `vertebra.framework.security._plugin.token_routes`, `refresh_tokens`, and `_refresh_stores` are absent from `sys.modules`; update the 3 WebSocket security tests to import `SecurityPlugin` from `vertebra.framework.security` (and `_SECURITY_CONTEXT_STATE_KEY` from `vertebra.framework.security._plugin`).
- Delete `src/py/vertebra/framework/security/plugin.py` and `src/py/vertebra/framework/security/_token_endpoints.py`.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Zero stale references | Run `rg -l --no-ignore-vcs "framework\.security\.(plugin\|_token_endpoints)\|from vertebra\.framework\.security import.*\b(plugin\|_token_endpoints)\b" src/py/ src/rs/vertebra-* tools/` | Zero matches |
| Lazy import probe | Run subprocess test in `test_plugin.py` | Importing `_plugin` loads zero `refresh_tokens`, `_refresh_stores`, `stores`, or `token_routes` modules |
| Full security and WebSocket suites | Run `test_plugin.py`, `test_token_endpoints.py`, `test_websocket_routes.py`, `test_websocket_route_security.py`, `test_websocket_seeds.py` | All tests pass |

## Verification

```bash
test -z "$(rg -l --no-ignore-vcs "framework\.security\.(plugin|_token_endpoints)|from vertebra\.framework\.security import.*\b(plugin|_token_endpoints)\b" src/py/ src/rs/vertebra-* tools/)"
uv run --no-sync ruff check src/py/vertebra/framework/security/ src/py/vertebra/framework/app/routing.py src/py/vertebra/server/_websocket_routes.py
uv run --no-sync mypy src/py/vertebra/framework/security/ src/py/vertebra/framework/app/routing.py src/py/vertebra/server/_websocket_routes.py
uv run --no-sync pyright src/py/vertebra/framework/security/
uv run --no-sync pytest src/py/tests/unit/framework/security/test_plugin.py src/py/tests/unit/framework/security/test_token_endpoints.py src/py/tests/unit/framework/test_websocket_routes.py src/py/tests/unit/server/test_websocket_route_security.py src/py/tests/unit/server/test_websocket_seeds.py -q --tb=short
```

## Acceptance Criteria

- `plugin.py` and `_token_endpoints.py` are deleted and replaced by `framework/security/_plugin/{__init__,core,token_routes,mechanisms,cli}.py`.
- Lazy-import isolation test passes without loading `token_routes` or `refresh_tokens`.
- All security, token-endpoint, and WebSocket tests pass alongside `ruff`, `mypy`, and `pyright`.
