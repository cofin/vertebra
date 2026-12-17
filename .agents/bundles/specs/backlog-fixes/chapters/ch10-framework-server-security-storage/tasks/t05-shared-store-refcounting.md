---
type: Task
id: "ch10:t05"
chapter_id: ch10-framework-server-security-storage
title: "Reference-count shared stores across multiple Vertebra apps (#516)"
description: "Track store acquisition counts across Vertebra applications in framework/app/core.py and framework/stores.py so shutting down one app does not close a store still used by another live app."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/app/core.py:280-345"
  - "src/py/vertebra/framework/app/core.py:1269-1302"
  - "src/py/vertebra/framework/stores.py:527-605"
  - "src/py/tests/unit/framework/test_stores.py:1-140"
files:
  - src/py/vertebra/framework/app/core.py
  - src/py/vertebra/framework/stores.py
tests:
  - src/py/tests/unit/framework/test_stores.py
estimated_loc: 115
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: app-core
    resource: "repo:src/py/vertebra/framework/app/core.py::Vertebra.shutdown"
    title: "Vertebra application store lifecycle and shutdown"
  - id: stores-plugin
    resource: "repo:src/py/vertebra/framework/stores.py::StoresPlugin"
    title: "StoresPlugin registration"
tags:
  - framework
  - stores
  - lifecycle
  - issue-516
completed_at: 2026-12-17T00:53:52Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the shared-store lifecycle half of GitHub issue `#516` by reference-counting shared store instances across `Vertebra` applications so shutting down one app does not prematurely close a store still bound to another app[^app-core][^stores-plugin].

Scope boundaries:
- Do not modify `InertiaPlugin`, `QueuePlugin`, or `SecurityPlugin` multi-app state (owned by `ch10:t06`).
- Do not modify `mount_subapp` or `register_plugin` (owned by `ch10:t10`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/app/core.py:280-345`, `1269-1302` — `Vertebra.__init__` store registration, `startup`, and `shutdown`[^app-core]
- `src/py/vertebra/framework/stores.py:527-605` — `StoresPlugin.on_app_init`[^stores-plugin]
- `src/py/tests/unit/framework/test_stores.py:1-140` — store and `StoresPlugin` unit tests

## Contracts & Edge Cases

- **Store lifecycle reference counting (`src/py/vertebra/framework/stores.py`, `src/py/vertebra/framework/app/core.py`)**:
  - Maintain a thread-safe (`threading.Lock`) process-wide identity registry (`_SHARED_STORE_REFS: dict[int, int]` or `WeakKeyDictionary` fallback for weakrefable stores plus id-keyed counter) with helpers `acquire_shared_stores(app_id: int, stores: Iterable[Any])` and `release_shared_stores(app_id: int, stores: Iterable[Any]) -> list[Any]`.
  - Track per-`app` active store acquisitions (idempotent if `startup()`/`shutdown()` runs multiple times on the same app, re-acquiring on `startup()` if previously shut down and restarted).
  - In `Vertebra.shutdown()`, release the app's claims and close only stores whose active reference count drops to `0`.
  - In `StoresPlugin.on_app_init`, avoid mutating shared `self._stores` per app; if `app_config.stores` already holds a different store for the same alias, preserve explicit overrides or document collision semantics without corrupting `self._stores`.

## Test Matrix

- **`src/py/tests/unit/framework/test_stores.py`**:
  - Two `Vertebra` apps sharing one `StoresPlugin` / `MemoryStore` (and a custom store tracking `aclose()` / `close()` calls): shut down `app1`, assert the shared store remains open and usable by `app2`, then shut down `app2` and assert `aclose()` runs once.
  - Verify `app.startup()` -> `app.shutdown()` -> `app.startup()` -> `app.shutdown()` re-acquires and closes cleanly.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/app/core.py src/py/vertebra/framework/stores.py src/py/tests/unit/framework/test_stores.py`
- `uv run --no-sync mypy src/py/vertebra/framework/app/core.py src/py/vertebra/framework/stores.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_stores.py -q --tb=short`

## Acceptance Criteria

- A store shared across multiple `Vertebra` apps stays open until the last referencing app shuts down.
- Repeated startup/shutdown cycles on a single app remain balanced and leak-free.
- Ruff, Mypy, and `test_stores.py` pass.
