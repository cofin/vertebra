---
type: Task
id: "ch06:t26"
chapter_id: ch06-monolith-rewrites
title: "Convert storage/_store.py into _store/{__init__,base,sync}.py and update verify_wheels.py sentinel"
description: "Convert storage/_store.py into a same-name package separating _BaseObjectStore from SyncObjectStore, update tools/scripts/verify_wheels.py core_sentinel, and preserve ch04 local root caching."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/storage/_store.py:60-140"
  - "src/py/vertebra/storage/_store.py:670-835"
  - "tools/scripts/verify_wheels.py:108-125"
files:
  - src/py/vertebra/storage/_store.py
  - src/py/vertebra/storage/_store/__init__.py
  - src/py/vertebra/storage/_store/base.py
  - src/py/vertebra/storage/_store/sync.py
  - tools/scripts/verify_wheels.py
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: storage-store
    resource: "repo:src/py/vertebra/storage/_store.py::_BaseObjectStore"
    title: "Object storage base and sync/async wrapper monolith"
  - id: verify-wheels
    resource: "repo:tools/scripts/verify_wheels.py::COMPANION_SPECS"
    title: "Wheel payload isolation verifier with storage core sentinel"
tags:
  - refactoring
  - python
  - storage
  - modularity
---

# Task ch06:t26 — Convert storage/_store.py into _store/{__init__,base,sync}.py and update verify_wheels.py sentinel

## Objective & Scope Boundary

Convert `src/py/vertebra/storage/_store.py` into a same-name package `src/py/vertebra/storage/_store/` so all eight internal callers (`storage/__init__.py`, `storage/_{arrow,files,signing,streaming}.py`, `cache/_{async,backends,sync}.py`) keep importing `vertebra.storage._store` without changes[^storage-store]. Extract `_BaseObjectStore` into `base.py`, move `SyncObjectStore` (and temporarily `AsyncObjectStore` until `ch06:t27`) into `sync.py`, delete `_store.py`, and update `core_sentinel` in `tools/scripts/verify_wheels.py`[^verify-wheels]. Preserve `ch04`'s cached local root `realpath` containment check in `_BaseObjectStore._resolve_local`.

## Bounded Read Manifest

- `src/py/vertebra/storage/_store.py:60-140` — `__all__` (26 exports) and `_BaseObjectStore` header.
- `src/py/vertebra/storage/_store.py:670-835` — `_resolve_local` (with `ch04` cached root `realpath`), key normalization, staging, glob, and compose helpers.
- `tools/scripts/verify_wheels.py:108-125` — `COMPANION_SPECS["storage"]` `core_sentinel="vertebra/storage/_store.py"`.

## Contracts & Edge Cases

- `src/py/vertebra/storage/_store/base.py`:
  - Own `_BaseObjectStore` with explicit `__slots__`, provider factory classmethods (`from_config`, `from_local`, `from_s3`, `from_gcs`, `from_azure`, `from_oci`, `from_r2`, `from_http`, `from_memory`), URL/GCS/signing/digest/local-root helpers, and `__all__ = ("_BaseObjectStore",)`.
- `src/py/vertebra/storage/_store/sync.py`:
  - Own `SyncObjectStore` (and temporarily `AsyncObjectStore` until `ch06:t27`).
- `src/py/vertebra/storage/_store/__init__.py`:
  - Re-export `_BaseObjectStore`, `SyncObjectStore`, `AsyncObjectStore`, and all 26 config/meta/token-cache/file exports matching the existing sorted `__all__` tuple.
- Update `tools/scripts/verify_wheels.py:117` from `core_sentinel="vertebra/storage/_store.py"` to `core_sentinel="vertebra/storage/_store/__init__.py"`.
- Delete `src/py/vertebra/storage/_store.py`. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Storage core and bulk suites | Run `test_storage_core_and_ranges.py` and `test_storage_bulk_checksums_and_backends.py` | All tests including local symlink containment pass |
| Wheel sentinel path exists | Verify `src/py/vertebra/storage/_store/__init__.py` matches `verify_wheels.py` | Sentinel resolves accurately |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `src/py/vertebra/storage/` and `tools/scripts/verify_wheels.py` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/storage/ tools/scripts/verify_wheels.py
uv run --no-sync mypy src/py/vertebra/storage/ tools/scripts/verify_wheels.py
uv run --no-sync pyright src/py/vertebra/storage/ tools/scripts/verify_wheels.py
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py -q --tb=short
```

## Acceptance Criteria

- `storage/_store.py` is deleted and replaced by `storage/_store/{__init__,base,sync}.py`.
- `tools/scripts/verify_wheels.py` points `core_sentinel` at `vertebra/storage/_store/__init__.py`.
- All 26 public exports and `ch04` local-root caching behavior stay intact and all tests pass.
