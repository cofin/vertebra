---
type: Task
id: "ch06:t03"
chapter_id: ch06-monolith-rewrites
title: "Extract framework/app/{routing,core,__init__}.py from framework/_app.py"
description: "Create framework/app/routing.py, framework/app/core.py defining State, HandlerInfo, MountAncestor, FlattenedMountRoute, and Vertebra with explicit __slots__, and framework/app/__init__.py."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t02"
read_set:
  - "src/py/vertebra/framework/_app.py:85-380"
  - "src/py/vertebra/framework/_app.py:645-1495"
  - "src/py/vertebra/framework/_app.py:1745-1999"
files:
  - src/py/vertebra/framework/app/routing.py
  - src/py/vertebra/framework/app/core.py
  - src/py/vertebra/framework/app/__init__.py
tests:
  - src/py/tests/unit/framework/test_app.py
estimated_loc: 255
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7db01c75
sources:
  - id: framework-app
    resource: "repo:src/py/vertebra/framework/_app.py::Vertebra"
    title: "Core Vertebra application monolith"
tags:
  - refactoring
  - python
  - framework
  - modularity
---

# Task ch06:t03 — Extract framework/app/{routing,core,__init__}.py from framework/_app.py

## Objective & Scope Boundary

Complete the `vertebra.framework.app` package by authoring `routing.py`, `core.py`, and `__init__.py` extracted from the post-`ch05` `src/py/vertebra/framework/_app.py`[^framework-app]. Do not delete `framework/_app.py` or switch external callers yet (`ch06:t04` performs the atomic switchover).

## Bounded Read Manifest

- `src/py/vertebra/framework/_app.py:85-380` — `__all__`, `State`, `HandlerInfo`, `MountAncestor`, `FlattenedMountRoute` (added in `ch01:t16`), `Vertebra.__slots__`, and `Vertebra.__init__`.
- `src/py/vertebra/framework/_app.py:645-1495` — `add_route`, `register`, HTTP verb decorators, `websocket`, `mount`, `ingress_route_table` (post-`ch01` flattened mounted routes), `ensure_dev_welcome_route`, `enable_docs`, lifecycle hooks, `_check_route_collisions`.
- `src/py/vertebra/framework/_app.py:1745-1999` — procedure registration, `_route`, WebSocket security fallbacks, handler wrapping, and module-level WebSocket helpers.

## Contracts & Edge Cases

- `src/py/vertebra/framework/app/routing.py`:
  - Own route/mount/procedure registration helpers (`add_route`, `register_target`, `mount_subapp`, `build_ingress_route_table`, `register_procedure_and_mount`, `build_route`, `check_route_collisions`, `wrap_registered_handler`, `ensure_dev_welcome_route`, `enable_docs`, `websocket_security_fallbacks`) plus private WebSocket DI helpers (`_websocket_from_state`, `_connect_authorization_from_state`, `_websocket_security_context`, `_websocket_principal`, `_websocket_authorization`).
  - Import `_SECURITY_CONTEXT_STATE_KEY` from `vertebra.framework.security.plugin` (updated to `vertebra.framework.security._plugin` in `ch06:t13`).
- `src/py/vertebra/framework/app/core.py`:
  - Define `LifecycleHook`, `State`, `HandlerInfo`, `MountAncestor`, `FlattenedMountRoute` (preserving `msgspec.Struct, frozen=True` with default `gc=True` from `ch01:t16`), and `Vertebra` with explicit `__slots__`, `__init__`, all `@property` getters, lifecycle methods (`lifespan`, `on_startup`, `on_shutdown`, `startup`, `shutdown`, `_run_hooks`), `ingress_route_table`, `withdraw_discovery_document`, `call_procedure`, `route_reverse`, `extend_dependencies`, and concise delegating public methods calling `offload`, `discovery`, `plugins`, and `routing`.
- `src/py/vertebra/framework/app/__init__.py`:
  - Re-export `CrossOriginIsolationPolicy`, `FlattenedMountRoute`, `HandlerInfo`, `LifecycleHook`, `MountAncestor`, `State`, `Vertebra`, and `_make_handler_id` with sorted `__all__` tuple (omitting `ch01`-deleted `activate_unbound_discovery`, `building_mount_target`, `mark_mount_target`).
- Enforce zero inline `#` comments, Google-style docstrings, and PEP 585/604/695 types.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Package import and exports | Import `Vertebra`, `State`, `HandlerInfo`, `MountAncestor`, `FlattenedMountRoute`, `_make_handler_id` from `vertebra.framework.app` | All public and flattened-mount symbols resolve cleanly without circular import errors |
| Static typing across package | Run `mypy` and `pyright` on `src/py/vertebra/framework/app/` | Zero type errors under `strict = true` |
| Lint and format | Run `ruff check` and `ruff format --check` on `src/py/vertebra/framework/app/` | Zero lint warnings |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/app/
uv run --no-sync ruff format --check src/py/vertebra/framework/app/
uv run --no-sync mypy src/py/vertebra/framework/app/
uv run --no-sync pyright src/py/vertebra/framework/app/
```

## Acceptance Criteria

- `src/py/vertebra/framework/app/` contains `__init__.py`, `core.py`, `routing.py`, `plugins.py`, `discovery.py`, and `offload.py`, each cleanly scoped and passing `ruff`, `mypy`, and `pyright`.
- `FlattenedMountRoute` and `MountAncestor` are exported from `vertebra.framework.app` for `server/_handler_spec.py` and `server/worker.py`.
- `Vertebra` retains explicit `__slots__` and every public method and property contract with zero inline `#` comments.

Expose the route builder via the public route method. Single-verb decorators pass http_method directly. A2A uses the same public registration method.
