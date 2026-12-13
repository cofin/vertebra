---
type: Task
id: "ch06:t27"
chapter_id: ch06-monolith-rewrites
title: "Extract storage/_store/async_store.py from _store/sync.py"
description: "Move AsyncObjectStore out of storage/_store/sync.py into storage/_store/async_store.py and update storage/_store/__init__.py."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t26"
read_set:
  - "src/py/vertebra/storage/_store/sync.py::AsyncObjectStore"
  - "src/py/vertebra/storage/_store/__init__.py:1-70"
files:
  - src/py/vertebra/storage/_store/sync.py
  - src/py/vertebra/storage/_store/async_store.py
  - src/py/vertebra/storage/_store/__init__.py
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
estimated_loc: 180
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: storage-store
    resource: "repo:src/py/vertebra/storage/_store.py::AsyncObjectStore"
    title: "Async object storage wrapper"
tags:
  - refactoring
  - python
  - storage
  - modularity
---

# Task ch06:t27 — Extract storage/_store/async_store.py from _store/sync.py

## Objective & Scope Boundary

Move `AsyncObjectStore` out of `src/py/vertebra/storage/_store/sync.py` into `src/py/vertebra/storage/_store/async_store.py` (using `async_store.py` because `async` is a Python keyword) and wire `SyncObjectStore.to_async` / `AsyncObjectStore.to_sync` cleanly without circular import errors[^storage-store].

## Bounded Read Manifest

- `src/py/vertebra/storage/_store/sync.py::AsyncObjectStore` — `AsyncObjectStore` and its `to_sync` conversion method.
- `src/py/vertebra/storage/_store/__init__.py:1-70` — package exports.

## Contracts & Edge Cases

- `src/py/vertebra/storage/_store/async_store.py`:
  - Own `AsyncObjectStore(_BaseObjectStore)` with explicit `__slots__` and `__all__ = ("AsyncObjectStore",)`.
  - Resolve `SyncObjectStore` in `to_sync` cleanly via `ensure_module("vertebra.storage._store.sync").SyncObjectStore` (or `import vertebra.storage._store.sync as _sync_mod` under `if TYPE_CHECKING:` + top-level module reference) without nested imports that trip `PLC0415`.
- `src/py/vertebra/storage/_store/sync.py`:
  - Retain only `SyncObjectStore(_BaseObjectStore)` with `__all__ = ("SyncObjectStore",)` and resolve `AsyncObjectStore` in `to_async` cleanly via `ensure_module("vertebra.storage._store.async_store").AsyncObjectStore`.
- `src/py/vertebra/storage/_store/__init__.py`:
  - Import `AsyncObjectStore` from `async_store.py` and keep the 26-symbol sorted `__all__` tuple identical.
- Zero inline `#` comments across all three files.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| `to_async()` and `to_sync()` round-trip | Call `SyncObjectStore.from_memory().to_async().to_sync()` | Returns valid store instances sharing the native handle without circular imports |
| Full storage unit suites | Run `test_storage_core_and_ranges.py` and `test_storage_arrow_and_streaming.py` | All tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `src/py/vertebra/storage/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/storage/
uv run --no-sync mypy src/py/vertebra/storage/
uv run --no-sync pyright src/py/vertebra/storage/
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_storage_arrow_and_streaming.py -q --tb=short
```

## Acceptance Criteria

- `storage/_store/` contains `__init__.py`, `base.py`, `sync.py`, and `async_store.py`.
- `to_async()` and `to_sync()` operate cleanly with zero `PLC0415` warnings and zero inline `#` comments.
- All static checks and storage unit suites pass.
