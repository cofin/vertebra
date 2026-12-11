---
type: Task
id: "native-websocket-routes:ch01:t19"
chapter_id: ch01-native-routes
title: SecurityPlugin index includes WebSocket routes
description: Add app.websocket_routes to SecurityPlugin._routes_by_app as a defensive guard, so a request type that exposes app still finds the WebSocket route plan.
status: draft
state: completed
priority: P3
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t03"]
read_set:
  - src/py/vertebra/framework/security/plugin.py
files:
  - src/py/vertebra/framework/security/plugin.py
  - src/py/tests/unit/framework/test_websocket_routes.py
tests:
  - src/py/tests/unit/framework/test_websocket_routes.py
estimated_loc: 30
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 5d35d839b
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "test_websocket_routes.py, security e2e, native WebSocket security suites 46 passed; ruff, mypy clean"
sources:
  - id: security-plugin
    resource: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
    title: "_resolve_session_cookie_on_ready builds _routes_by_app; _route_for_request returns from it without fallback"
tags: [security, websocket]
---

## Objective & Scope Boundary

Close a latent gap [^security-plugin]. `_route_for_request` returns `_routes_by_app[id(app)].get(handler_id)` without falling back when a request exposes `app`. Native `Request` has no `app` attribute, so the fallback serves every request at the plan commit. This guard keeps WebSocket plans reachable if that changes.

## Bounded Read Manifest

- `security/plugin.py`: `_resolve_session_cookie_on_ready`, `_route_for_request`.

## Contracts & Edge Cases

- `_resolve_session_cookie_on_ready` indexes `(*app.routes, *app.websocket_routes)`.
- No other `SecurityPlugin` change.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_security_plugin_app_index_holds_websocket_route` | After app ready, `plugin._routes_by_app[id(app)]` holds the WebSocket handler ID |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/security/plugin.py src/py/tests/unit/framework/test_websocket_routes.py
uv run --no-sync mypy src/py/vertebra/framework/security/plugin.py
uv run --no-sync pytest src/py/tests/unit/framework/test_websocket_routes.py src/py/tests/unit/framework/security/test_security_platform_e2e.py -q --tb=short
```

## Acceptance Criteria

- The test passes, and the security e2e suite passes.

[^security-plugin]: repo:src/py/vertebra/framework/security/plugin.py::SecurityPlugin
