---
type: Task
id: "ch06:t02"
chapter_id: ch06-monolith-rewrites
title: "Extract framework/app/{offload,discovery,plugins}.py from framework/_app.py"
description: "Create focused offload, discovery, and plugin submodules under src/py/vertebra/framework/app/ preserving all upstream ch01-ch05 behavior and strict Python layout rules."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/_app.py:555-645"
  - "src/py/vertebra/framework/_app.py:1495-1745"
  - "src/py/vertebra/framework/_app.py:1835-1965"
files:
  - src/py/vertebra/framework/app/offload.py
  - src/py/vertebra/framework/app/discovery.py
  - src/py/vertebra/framework/app/plugins.py
tests:
  - src/py/tests/unit/framework/test_app.py
estimated_loc: 240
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

# Task ch06:t02 — Extract framework/app/{offload,discovery,plugins}.py from framework/_app.py

## Objective & Scope Boundary

Create the first three submodules of the new `vertebra.framework.app` package (`offload.py`, `discovery.py`, and `plugins.py`) extracted from the post-`ch05` state of `src/py/vertebra/framework/_app.py`[^framework-app]. Do not modify or delete `framework/_app.py` yet (switchover runs atomically in `ch06:t04`). Preserve all upstream `ch01`–`ch05` changes (such as `withdraw_discovery_document`, SHA-256 discovery updates, and removal of `_INSTANCES` and `_BUILDING_MOUNT_TARGET`).

## Bounded Read Manifest

- `src/py/vertebra/framework/_app.py:555-645` — `_vertebra_offload_config_json`, `build_offload_plan`, `publish_discovery_document`, `withdraw_discovery_document` (post-`ch01`), `extend_dependencies`.
- `src/py/vertebra/framework/_app.py:1495-1745` — `_check_app_divergence`, `_register_plugin`, discovery helpers, `_refresh_bound_route_metadata`.
- `src/py/vertebra/framework/_app.py:1835-1965` — `_build_app_registry`, `_is_plugin`, `_run_dynamic_plugin_init`, `_RouteLayers`.

## Contracts & Edge Cases

- `src/py/vertebra/framework/app/offload.py`:
  - Define `_RouteLayers` (preserving `ch02` GC audit settings), `build_offload_plan(app: Vertebra) -> OffloadPlan`, and `serialize_offload_config_json(app: Vertebra) -> str`.
  - `__all__ = ("_RouteLayers", "build_offload_plan", "serialize_offload_config_json")`.
- `src/py/vertebra/framework/app/discovery.py`:
  - Define typed helpers operating on `app: Vertebra`: `publish_discovery_document`, `withdraw_discovery_document`, `activate_discovery`, `send_discovery_document`, and `is_discovery_shadowed`.
  - Reflect the post-`ch01` discovery contract (no `_INSTANCES`, no `_BUILDING_MOUNT_TARGET`, no `_worker_discovery_paths`).
- `src/py/vertebra/framework/app/plugins.py`:
  - Define typed helpers operating on `app: Vertebra`: `build_app_registry`, `check_app_divergence`, `is_plugin`, `register_plugin`, `run_dynamic_plugin_init`, and `refresh_bound_route_metadata`.
- Use `if TYPE_CHECKING:` to import `Vertebra` from `vertebra.framework.app.core` to avoid circular imports at runtime.
- Enforce strict layout in all three files: module docstring, grouped top-level imports, `if TYPE_CHECKING:`, sorted `__all__` tuple, public helpers first, private helpers below, zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Static lint & formatting | Run `ruff check` and `ruff format --check` on the three new files | Zero lint or import-order violations |
| Strict typing | Run `mypy` on the three new files once paired with `core.py` in `ch06:t03` (syntax/import check here) | Clean module syntax and type annotations |
| Existing app baseline | Run `src/py/tests/unit/framework/test_app.py` | Existing suite remains green prior to switchover |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/app/offload.py src/py/vertebra/framework/app/discovery.py src/py/vertebra/framework/app/plugins.py
uv run --no-sync ruff format --check src/py/vertebra/framework/app/offload.py src/py/vertebra/framework/app/discovery.py src/py/vertebra/framework/app/plugins.py
uv run --no-sync pytest src/py/tests/unit/framework/test_app.py -q --tb=short
```

## Acceptance Criteria

- `offload.py`, `discovery.py`, and `plugins.py` exist under `src/py/vertebra/framework/app/` with sorted `__all__` tuples, Google-style docstrings, and zero inline `#` comments.
- All post-`ch01` discovery and post-`ch02` struct GC semantics are preserved verbatim.
- `framework/_app.py` remains untouched until `ch06:t04`.

Discovery activation serves the current mount paths. Drop the unused preloaded flag. There is no separate root tracker.
