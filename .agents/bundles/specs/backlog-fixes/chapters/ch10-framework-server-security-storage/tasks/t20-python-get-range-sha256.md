---
type: Task
id: "ch10:t20"
chapter_id: ch10-framework-server-security-storage
title: "Expose expected_sha256 on Python SyncObjectStore.get_range and AsyncObjectStore.get_range (#528)"
description: "Forward optional expected_sha256 on SyncObjectStore.get_range and AsyncObjectStore.get_range and add Python storage unit tests covering matching and mismatched ranged digests."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch10:t19"
read_set:
  - "src/py/vertebra/storage/_sync.py:378-383"
  - "src/py/vertebra/storage/_async.py:374-380"
  - "src/py/tests/unit/storage/test_storage_core_and_ranges.py:1-160"
files:
  - src/py/vertebra/storage/_sync.py
  - src/py/vertebra/storage/_async.py
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
estimated_loc: 85
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: py-sync-store
    resource: "repo:src/py/vertebra/storage/_sync.py::SyncObjectStore.get_range"
    title: "Python SyncObjectStore.get_range facade"
  - id: py-async-store
    resource: "repo:src/py/vertebra/storage/_async.py::AsyncObjectStore.get_range"
    title: "Python AsyncObjectStore.get_range facade"
tags:
  - storage
  - python
  - checksums
  - issue-528
completed_at: 2026-12-17T01:11:06Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the Python facade portion of GitHub issue `#528` by accepting `expected_sha256: str | None = None` on `SyncObjectStore.get_range` and `AsyncObjectStore.get_range` and adding parameterized Python tests for matching and mismatched digests[^py-sync-store][^py-async-store].

Scope boundaries:
- Do not modify Rust files or `_storage.pyi` (owned by `ch10:t19`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/storage/_sync.py:378-383` — `SyncObjectStore.get_range`[^py-sync-store]
- `src/py/vertebra/storage/_async.py:374-380` — `AsyncObjectStore.get_range`[^py-async-store]
- `src/py/tests/unit/storage/test_storage_core_and_ranges.py:1-160` — storage range read unit tests

## Contracts & Edge Cases

- **`SyncObjectStore.get_range` (`src/py/vertebra/storage/_sync.py`)** and **`AsyncObjectStore.get_range` (`src/py/vertebra/storage/_async.py`)**:
  - Update signatures to `(self, path: str, offset: int, length: int, *, expected_sha256: str | None = None) -> bytes`.
  - Forward `expected_sha256=expected_sha256` to `self._require_native().get_range(key, offset, length, expected_sha256=expected_sha256)`.
  - Ensure `IntegrityError` propagates cleanly on digest mismatch and `ValueError` on malformed SHA-256 strings without altering unverified `get_range` calls.

## Test Matrix

- **`src/py/tests/unit/storage/test_storage_core_and_ranges.py`**:
  - `@pytest.mark.parametrize` test across `memory://` and `file://` for both `SyncObjectStore` and `AsyncObjectStore`:
    - Matching `expected_sha256` on a mid-object byte range returns exact range bytes.
    - Mismatched `expected_sha256` raises `IntegrityError` with `"sha256"` algorithm detail.
    - Malformed `expected_sha256` raises `ValueError`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/storage/_sync.py src/py/vertebra/storage/_async.py src/py/tests/unit/storage/test_storage_core_and_ranges.py`
- `uv run --no-sync mypy src/py/vertebra/storage/_sync.py src/py/vertebra/storage/_async.py`
- `uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py -q --tb=short`

## Acceptance Criteria

- Both `SyncObjectStore.get_range` and `AsyncObjectStore.get_range` accept and enforce `expected_sha256`.
- Ruff, Mypy, and `test_storage_core_and_ranges.py` pass.
