---
type: Task
id: "ch04:t10"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Cache local object storage root realpath once per store"
description: "Resolve and cache _local_root_resolved and _local_root_prefix once in _BaseObjectStore.__init__ and replace per-call Path.resolve() in _resolve_local with os.path.realpath prefix containment."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/storage/_store.py:120-205"
  - "src/py/vertebra/storage/_store.py:665-690"
  - "src/py/vertebra/storage/_store.py:745-770"
  - "src/py/tests/unit/storage/test_storage_core_and_ranges.py:1-140"
files:
  - src/py/vertebra/storage/_store.py
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
estimated_loc: 90
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 37272efa
sources:
  - id: storage-store
    resource: "repo:src/py/vertebra/storage/_store.py::_BaseObjectStore"
    title: "Python object storage local path containment"
tags:
  - storage
  - performance
  - security
---

# ch04:t10 — Cache Local Object Storage Root Realpath Once per Store

## Objective & Scope Boundary

Eliminate the redundant `self._local_root.resolve()` filesystem syscall executed on every local storage operation in `src/py/vertebra/storage/_store.py::_resolve_local` by caching `self._local_root_resolved` and `self._local_root_prefix` once in `_BaseObjectStore.__init__` and using `os.path.realpath` prefix containment[^storage-store].

## Bounded Read Manifest

- `src/py/vertebra/storage/_store.py:120-205` — `_BaseObjectStore.__init__`, `_resolve_local`, and `_key`.
- `src/py/vertebra/storage/_store.py:665-690` — sync store callers of `_resolve_local`.
- `src/py/vertebra/storage/_store.py:745-770` — async store callers of `_resolve_local`.
- `src/py/tests/unit/storage/test_storage_core_and_ranges.py:1-140` — local storage path traversal and core CRUD tests.

## Contracts & Edge Cases

- On `_BaseObjectStore` (`src/py/vertebra/storage/_store.py:130-140`):
  - Add `"_local_root_resolved"` and `"_local_root_prefix"` to `_BaseObjectStore.__slots__` (keeping alphabetical order alongside `"_local_root"`).
- In `_BaseObjectStore.__init__`:
  - When `self._local_root is not None`, compute once:
    - `self._local_root_resolved: str | None = os.path.realpath(os.fspath(self._local_root))`
    - `self._local_root_prefix: str | None = self._local_root_resolved + os.sep if not self._local_root_resolved.endswith(os.sep) else self._local_root_resolved`
  - When `self._local_root is None`, set both attributes to `None`.
- In `_resolve_local(self, key: str) -> str` (or `Path` matching existing return contract):
  - Reject `..` traversal or symlink escapes by computing `candidate = os.path.realpath(os.path.join(root_resolved, normalized_key))` and verifying `candidate == root_resolved or candidate.startswith(root_prefix)`.
  - Preserve the exact exception type and message format raised today when a path escapes `_local_root`.
- Edge cases:
  - Root path equal to filesystem root `"/"` must not double-append `os.sep` (`"//"` breaks `startswith`).
  - Sibling directory with shared prefix (for example `/tmp/store` vs `/tmp/store-evil/secret`) must be rejected because `root_prefix` includes trailing `os.sep`.
  - Symlinks inside `_local_root` pointing outside `_local_root` must still be rejected via `os.path.realpath(candidate)`.
  - Zero inline `#` comments in Python; use PEP 585/604 types and Google docstrings.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Normal nested keys and repeated lookups | `test_storage_core_and_ranges.py` | Reads/writes resolve accurately without invoking `Path.resolve()` on `_local_root` per call. |
| Traversal (`../`) and sibling-prefix bypass (`/tmp/store-evil`) | `test_storage_core_and_ranges.py` | Both raise the expected path-escape error. |
| Symlink inside root pointing outside root | `test_storage_core_and_ranges.py` | Rejected by `os.path.realpath` containment check. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/storage/_store.py src/py/tests/unit/storage/test_storage_core_and_ranges.py
uv run --no-sync mypy src/py/vertebra/storage/_store.py
```

## Acceptance Criteria

- [x] `_BaseObjectStore.__slots__` declares `"_local_root_resolved"` and `"_local_root_prefix"`, and `_BaseObjectStore.__init__` populates both once per store.
- [x] `_resolve_local` enforces realpath containment against `..`, sibling-prefix paths, and escaping symlinks without per-call `self._local_root.resolve()`.
- [x] Pytest, Ruff, and Mypy checks pass with zero errors.
