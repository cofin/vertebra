---
type: Task
id: "ch10:t06"
chapter_id: ch10-framework-server-security-storage
title: "Isolate multi-app plugin state and reject non-reentrant plugin reuse (#516)"
description: "Isolate per-app SSR/CSP state in InertiaPlugin, reference-count shared SecurityPlugin cleanup hooks and per-app session cookies, and raise ImproperConfigurationError early when a non-reentrant QueuePlugin is attached to multiple apps."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch10:t02"
  - "ch10:t05"
read_set:
  - "src/py/vertebra/framework/frontend/inertia/__init__.py:416-470"
  - "src/py/vertebra/framework/queues/plugin.py:143-199"
  - "src/py/vertebra/framework/security/plugin/core.py:425-545"
  - "src/py/tests/unit/framework/test_plugins.py:1-140"
files:
  - src/py/vertebra/framework/frontend/inertia/__init__.py
  - src/py/vertebra/framework/queues/plugin.py
  - src/py/vertebra/framework/security/plugin/core.py
tests:
  - src/py/tests/unit/framework/test_plugins.py
estimated_loc: 155
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: inertia-plugin
    resource: "repo:src/py/vertebra/framework/frontend/inertia/__init__.py::InertiaPlugin"
    title: "InertiaPlugin middleware pair and SSR client adoption"
  - id: queue-plugin
    resource: "repo:src/py/vertebra/framework/queues/plugin.py::QueuePlugin"
    title: "QueuePlugin application binding"
  - id: sec-plugin
    resource: "repo:src/py/vertebra/framework/security/plugin/core.py::SecurityPlugin"
    title: "SecurityPlugin multi-app lifecycle and session state"
tags:
  - framework
  - plugins
  - multi-app
  - issue-516
completed_at: 2026-12-17T01:10:42Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the multi-app plugin collision half of GitHub issue `#516` across `InertiaPlugin`, `QueuePlugin`, and `SecurityPlugin`[^inertia-plugin][^queue-plugin][^sec-plugin].

Scope boundaries:
- Do not modify `StoresPlugin` or `Vertebra.shutdown` (owned by `ch10:t05`).
- Do not modify `app/plugins.py` registration order (owned by `ch10:t10`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/frontend/inertia/__init__.py:416-470` — `InertiaPlugin.on_app_init`, `_configure_csp_nonce`, `_adopt_ssr_client`[^inertia-plugin]
- `src/py/vertebra/framework/queues/plugin.py:143-199` — `QueuePlugin.on_app_init`, `_bind_app_di`, `_on_shutdown`[^queue-plugin]
- `src/py/vertebra/framework/security/plugin/core.py:425-545` — `SecurityPlugin.on_app_init` and shutdown hooks[^sec-plugin]
- `src/py/tests/unit/framework/test_plugins.py:1-140` — plugin lifecycle tests

## Symbol & Signature Contracts

1. **`InertiaPlugin` (`src/py/vertebra/framework/frontend/inertia/__init__.py`)**:
   - Create per-app `AsyncInertiaMiddleware`, `SyncInertiaMiddleware`, and `InertiaRedirectMiddleware` instances inside `on_app_init` (keeping `self._async_middleware`, `self._sync_middleware`, and `self._redirect_middleware` for the primary registration). Isolate per `app_config` when attached to another app without overwriting earlier SSR client or CSP state.
   - Reference-count owned SSR client shutdown across attached apps so shutting down one app does not close the SSR client used by another live app.
2. **`QueuePlugin` (`src/py/vertebra/framework/queues/plugin.py`)**:
   - Fail fast in `on_app_init` (in addition to `_bind_app_di`) with a clear `ImproperConfigurationError` if a `QueuePlugin` instance is already attached to a different `AppConfig` / `Vertebra` application, keeping one `QueuePlugin` strictly single-app without mutating prior app state.
3. **`SecurityPlugin` (`src/py/vertebra/framework/security/plugin/core.py`)**:
   - Reference-count owned `_jwks_verifier` and `_iap_sources` shutdown across attached apps so shutting down one app keeps shared verifiers alive for sibling apps, and track resolved session cookie names per app rather than overwriting a single global `_resolved_session_cookie` field.

## Edge Cases & Error Semantics

- **Backward compatibility**: `plugin.async_middleware` and `plugin.sync_middleware` properties continue returning the default/first middleware pair so existing single-app callers and tests work unchanged.
- **Repeated `on_app_init` on same app**: Re-initializing or dynamically updating the same app must remain idempotent and not falsely trigger the multi-app `QueuePlugin` guard.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/framework/test_plugins.py`**:
  - Verify two `Vertebra` apps sharing one `InertiaPlugin` (one with `SSRPlugin` and one without, or with different `SecurityPlugin` CSP settings) keep independent SSR clients and CSP flags without overwriting each other.
  - Verify attaching one `QueuePlugin` to two distinct `Vertebra` apps raises `ImproperConfigurationError` cleanly.
  - Verify two `Vertebra` apps sharing one `SecurityPlugin` keep owned JWKS/IAP clients alive until the final app shuts down and isolate per-app session cookies.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/frontend/inertia/__init__.py src/py/vertebra/framework/queues/plugin.py src/py/vertebra/framework/security/plugin/core.py src/py/tests/unit/framework/test_plugins.py`
- `uv run --no-sync mypy src/py/vertebra/framework/frontend/inertia/__init__.py src/py/vertebra/framework/queues/plugin.py src/py/vertebra/framework/security/plugin/core.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_plugins.py -q --tb=short`

## Acceptance Criteria

- Multi-app `InertiaPlugin` and `SecurityPlugin` instances isolate per-app state and refcount shared resources cleanly.
- Non-reentrant `QueuePlugin` fails fast with `ImproperConfigurationError` when reused across two apps.
- Ruff, Mypy, and `test_plugins.py` pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` lines 108–110 (`InertiaPlugin` and `StoresPlugin` multi-app notes) once `ch10:t05` and `ch10:t06` land.
- `InertiaPlugin` stores an internal `_InertiaAppBinding` wrapper in secondary apps' `state["inertia_plugin"]` so `compile_handler_spec` / `_wrap_inertia_handler_spec` resolves each app's isolated middleware pair without modifying `src/py/vertebra/server/dispatch/handlers.py`; primary app retains `self` and `app.plugins.get(InertiaPlugin)` returns `self` on every app.
- Full-repo `make lint-py` failed on two pre-existing `mypy` errors in other in-progress `ch10` worksheets (`src/py/tests/unit/server/test_websocket_route_security.py:642` and `src/py/tests/unit/framework/test_stores.py:954`); scoped `ruff`, `mypy`, `pyright`, and `pytest` on all `ch10:t06` files exited `0`.
