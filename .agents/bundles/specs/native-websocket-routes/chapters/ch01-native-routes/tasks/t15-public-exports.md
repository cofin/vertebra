---
type: Task
id: "native-websocket-routes:ch01:t15"
chapter_id: ch01-native-routes
title: Public exports
description: Export WebSocket, WebSocketRouteOptions, and the module-level websocket decorator lazily from vertebra.framework and vertebra.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t03"]
read_set:
  - src/py/vertebra/framework/__init__.py
  - src/py/vertebra/__init__.py
files:
  - src/py/vertebra/framework/__init__.py
  - src/py/vertebra/__init__.py
  - src/py/tests/unit/framework/test_websocket_routes.py
tests:
  - src/py/tests/unit/framework/test_websocket_routes.py
estimated_loc: 40
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 346fab62e
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "test_websocket_routes.py 12 passed; vertebra import stays lazy; ruff, mypy, pyright clean"
sources:
  - id: framework-init
    resource: repo:src/py/vertebra/framework/__init__.py
    title: "Lazy export map and TYPE_CHECKING imports"
  - id: root-init
    resource: repo:src/py/vertebra/__init__.py
    title: "Top-level lazy exports"
tags: [exports, websocket]
---

## Objective & Scope Boundary

Expose the public names [^framework-init] [^root-init]. No snapshot of `__all__`.

## Bounded Read Manifest

- `framework/__init__.py`: the `TYPE_CHECKING` block, `__all__`, and the lazy map (for example the `TypeDependency` entry).
- `vertebra/__init__.py`: the same three places.

## Contracts & Edge Cases

- Add `WebSocket` (`vertebra.framework._websocket`), `WebSocketRouteOptions` and `websocket` (`vertebra.framework._router`) to both modules in all three places.
- Importing `vertebra` stays lazy: no new eager imports.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_public_websocket_names_resolve` | `from vertebra import WebSocket, WebSocketRouteOptions, websocket` returns the framework objects |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/__init__.py src/py/vertebra/__init__.py src/py/tests/unit/framework/test_websocket_routes.py
uv run --no-sync mypy src/py/vertebra/framework/__init__.py src/py/vertebra/__init__.py
uv run --no-sync pytest src/py/tests/unit/framework/test_websocket_routes.py -q --tb=short
```

## Acceptance Criteria

- The test passes, and `make lint`'s Pyright step accepts the new names.

## Notes & Discoveries

- The t19 index test is in the same test module and passes from `5d35d839b` on.

[^framework-init]: repo:src/py/vertebra/framework/__init__.py
[^root-init]: repo:src/py/vertebra/__init__.py
