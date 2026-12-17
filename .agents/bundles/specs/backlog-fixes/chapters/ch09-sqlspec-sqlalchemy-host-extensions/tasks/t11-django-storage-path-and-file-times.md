---
type: Task
id: "ch09:t11"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Support local path() and file timestamp queries on DjangoStorage (#508)"
description: "Implement local filesystem stat-backed get_created_time and get_accessed_time alongside local:// scheme handling on DjangoStorage while preserving clear NotImplementedError on remote stores."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/django/storage.py:199-238"
  - "src/py/tests/unit/extensions/django/test_storage.py:284-327"
files:
  - src/py/vertebra/extensions/django/storage.py
tests:
  - src/py/tests/unit/extensions/django/test_storage.py
estimated_loc: 95
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: django-storage
    resource: "repo:src/py/vertebra/extensions/django/storage.py::DjangoStorage"
    title: "Django object storage path and timestamp helpers"
tags:
  - django
  - storage
  - timestamps
completed_at: 2026-12-17T00:12:42Z
blocked_reason: null
---

# Task ch09:t11 — Support local path() and file timestamp queries on DjangoStorage (#508)

## Objective & Scope Boundary

Complete `path()`, `get_accessed_time()`, `get_created_time()`, and `get_modified_time()` on `DjangoStorage` in `src/py/vertebra/extensions/django/storage.py`[^django-storage]. Live inspection confirmed `path()` (`file://`) and `get_modified_time()` already exist; extend `path()` for `"local"` scheme aliases if present, implement `get_created_time()` and `get_accessed_time()` using local `os.stat` for `file://`/`local://` stores and `ObjectMetadata.attributes` when provided, and update `test_storage.py` to test both local and remote/memory stores. Covers GitHub issue `#508` only.

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/storage.py:199-238` (`path`, `get_modified_time`, `get_created_time`, `get_accessed_time`)
- `src/py/tests/unit/extensions/django/test_storage.py:284-327` (`test_django_storage_naming_files_and_metadata`)

## Contracts & Edge Cases

- In `DjangoStorage.path(self, name: str) -> str`:
  - Treat `self._store.scheme in {"file", "local"}` as local filesystem stores, resolving `(root / key).resolve()` with traversal guard (`_SuspiciousFileOperation`) and raising `NotImplementedError` for remote/in-memory stores (`memory://`, `s3://`, `gs://`, `az://`, `oci://`).
- In `DjangoStorage.get_created_time(self, name: str) -> datetime` and `get_accessed_time(self, name: str) -> datetime`:
  - When `self._store.scheme in {"file", "local"}`, stat `Path(self.path(name))` (propagating `FileNotFoundError` when absent): use `getattr(st, "st_birthtime", st.st_ctime)` for `get_created_time` and `st.st_atime` for `get_accessed_time`, returning timezone-aware `UTC` `datetime` instances.
  - Otherwise, inspect `self._store.head(key).attributes` for ISO-8601 `"created_at"`/`"creation_time"` or `"accessed_at"`/`"access_time"` metadata if present; if absent or unparseable, raise clear `NotImplementedError`.
- Keep `get_modified_time()` checking `self._store.head(key).last_modified` (aware UTC `datetime`), falling back to `stat().st_mtime` on local files if `last_modified` is missing.

## Test Matrix

- Update and extend `src/py/tests/unit/extensions/django/test_storage.py`:
  - Verify `LocalConfig` (`file://`) returns `path()`, aware UTC `get_modified_time()`, `get_created_time()`, and `get_accessed_time()`.
  - Verify `MemoryConfig` and `S3Config` (remote store double / config) raise `NotImplementedError` on `path()`, `get_created_time()`, and `get_accessed_time()`, and verify path-traversal inputs still raise `SuspiciousFileOperation`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/storage.py src/py/tests/unit/extensions/django/test_storage.py && uv run --no-sync mypy src/py/vertebra/extensions/django/storage.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_storage.py -q --tb=short
```

## Acceptance Criteria

- Issue `#508` criteria pass: `path()`, `get_accessed_time()`, `get_created_time()`, and `get_modified_time()` work on local stores and raise `NotImplementedError` cleanly on remote/memory stores without metadata.
- `ruff`, `mypy`, and `test_storage.py` pass with zero errors.
