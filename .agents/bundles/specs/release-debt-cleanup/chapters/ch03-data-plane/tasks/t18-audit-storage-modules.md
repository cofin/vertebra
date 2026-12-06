---
type: Task
id: "ch03-data-plane:t18"
chapter_id: ch03-data-plane
title: "Type storage file and arrow native handles"
description: "Type native _storage handles in storage/_files.py under TYPE_CHECKING and type _BatchReader/_BatchWriter generator closing in storage/_arrow.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t09"
read_set:
  - "src/py/vertebra/storage/_files.py"
  - "src/py/vertebra/storage/_arrow.py"
  - "src/py/vertebra/_storage.pyi"
files:
  - src/py/vertebra/storage/_files.py
  - src/py/vertebra/storage/_arrow.py
tests:
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_multicloud_storage.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: d77b0832
last_reviewed_commit: null
verification_evidence: "storage/_files.py + _arrow.py typed (0 Any in _files.py), 293 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: d77b0832
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: storage-files
    resource: src/py/vertebra/storage/_files.py
    title: "Storage file handles"
tags:
  - storage
  - typing
  - over-check
---

# Type storage file and arrow native handles

## Objective & Scope Boundary

Apply concrete R1 and R5 typing cuts to `storage/_files.py` and `storage/_arrow.py`[^scout][^root-spec]. `storage/_config.py`, `storage/_secrets.py`, and `storage/_streaming.py` are clean and out of scope. Class: `equivalent`.

## Bounded Read Manifest

- `storage/_files.py:47,50,54,144,153,504-505,510,605,728,858`: `Any`-typed `_storage` handles and helper signatures[^storage-files].
- `storage/_arrow.py:483,565,641-643,790`: `_BatchReader.open`, `_read_table`, and `_BatchWriter._batches` typing and closing.
- `src/py/vertebra/_storage.pyi`: native storage stub classes.

## Contracts & Edge Cases

- `storage/_files.py:47,50,54,144,153,504-505,510,605,728,858`: type `_store`, `_stream_reader`, `_upload`, `_open_stream_reader`, `_detach_buffers`, `_finalize_result`, and `_ensure_upload` against `vertebra._storage` stub classes imported under `TYPE_CHECKING`.
- `storage/_arrow.py:483,565,641-643,790`: type `source` on `_BatchReader.open` and `_read_table`; type `_BatchWriter._batches: Generator[Any, None, None] | None` and call `self._batches.close()` directly without attribute probing.
- Keep `getattr(source, "close", None)` at `storage/_arrow.py:646` for caller-supplied user iterators.
- Keep `except BaseException` rollback-and-reraise blocks in `_files.py` (keep list).

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Storage file read/write | Sync and async file handles | Identical streaming, upload finalize, and rollback behavior. |
| Arrow batch reader/writer | Native stream and user iterator | `_batches.close()` called directly; user iterator close probe kept. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_arrow_and_streaming.py src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_multicloud_storage.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `_files.py` types `_store`, `_stream_reader`, `_upload`, `_open_stream_reader`, `_detach_buffers`, `_finalize_result`, and `_ensure_upload` against `vertebra._storage` stub classes under `TYPE_CHECKING`.
- `_arrow.py` types `source` and `_BatchWriter._batches: Generator[Any, None, None] | None`, calls `self._batches.close()` directly, and keeps `getattr(source, "close", None)` at `:646`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^storage-files]: `src/py/vertebra/storage/_files.py` — Storage file handles.
