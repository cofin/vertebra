---
type: Task
id: "ch08:t02"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Add job metadata contract to TaskEnvelope, TaskRecord, sql_queue, and resp_queue (#488)"
description: "Add metadata fields to TaskEnvelope and TaskRecord, decode JSON metadata alongside QueueExtraColumn in sql_queue.py, and persist metadata JSON in RESPQueueStoreBase."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t01"
read_set:
  - "src/py/vertebra/framework/queues/base.py:227-295"
  - "src/py/vertebra/db/driver/sql_queue.py:39-160"
  - "src/py/vertebra/db/driver/resp_queue.py:694-750"
  - "src/py/tests/unit/db/driver/test_sql_queue_base.py:42-77"
  - "src/py/tests/unit/db/driver/test_sql_queue_base.py:108-145"
files:
  - src/py/vertebra/framework/queues/base.py
  - src/py/vertebra/db/driver/sql_queue.py
  - src/py/vertebra/db/driver/resp_queue.py
tests:
  - src/py/tests/unit/db/driver/test_sql_queue_base.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_queue.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: queues-base
    resource: "repo:src/py/vertebra/framework/queues/base.py::TaskEnvelope"
    title: "TaskEnvelope and TaskRecord structs"
  - id: sql-queue
    resource: "repo:src/py/vertebra/db/driver/sql_queue.py::row_to_queue_entry"
    title: "SQL queue row mapping and metadata decoding"
  - id: resp-queue
    resource: "repo:src/py/vertebra/db/driver/resp_queue.py::RESPQueueStoreBase"
    title: "RESP queue store record serialization"
tags:
  - queues
  - metadata
  - sql-queue
  - resp-queue
  - issue-488
completed_at: 2026-12-16T21:21:37Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the foundational contract for GitHub issue `#488` by adding arbitrary JSON-serializable `metadata` support to `TaskEnvelope` and `TaskRecord`, decoding JSON `metadata` columns in `row_to_queue_entry` alongside `QueueExtraColumn`, and persisting `metadata` in `RESPQueueStoreBase`[^queues-base][^sql-queue][^resp-queue].

Scope boundaries:
- Per-dialect SQL DDL/columns for SQLite, PostgreSQL, Oracle, and Spanner live in `ch08:t03` and `ch08:t04`.
- Backend adapters (`backends/sql.py`, `backends/memory.py`, `backends/resp.py`, `backends/core.py`) live in `ch08:t05` and `ch08:t10`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/base.py:227-295` — `TaskEnvelope` (`array_like=True`) and `TaskRecord`[^queues-base]
- `src/py/vertebra/db/driver/sql_queue.py:39-160` — `serialize_headers`, `parse_headers`, and `row_to_queue_entry`[^sql-queue]
- `src/py/vertebra/db/driver/resp_queue.py:694-750` — `RESPQueueStoreBase._build_enqueue_args` and `_record_to_entry`[^resp-queue]
- `src/py/tests/unit/db/driver/test_sql_queue_base.py:42-77` — `test_companions_and_row_mapping`
- `src/py/tests/unit/db/driver/test_sql_queue_base.py:108-145` — `_SCHEMA` fixture and `test_shared_queue_operations`

## Symbol & Signature Contracts

1. **`TaskEnvelope` and `TaskRecord` (`src/py/vertebra/framework/queues/base.py`)**:
   - Append trailing optional field `metadata: dict[str, Any] = msgspec.field(default_factory=dict)` to `TaskEnvelope` (preserving `array_like=True` wire compatibility with shorter serialized arrays) and `TaskRecord`.
2. **`sql_queue.py` (`src/py/vertebra/db/driver/sql_queue.py`)**:
   - Add `serialize_metadata(metadata: Mapping[str, Any] | None) -> str | None` returning `None` when empty or `encode_json(dict(metadata))` when non-empty, and `parse_metadata(val: Any) -> dict[str, Any]` decoding `dict`, `str`, or buffer JSON into `dict[str, Any]` (returning `{}` for `None`).
   - Update `row_to_queue_entry` to compute `merged_metadata = parse_metadata(row.get("metadata"))`, then overlay `{column.key: row.get(column.name.lower()) for column in extra_columns}`.
   - Update `_BaseSqlQueueStore._select_entry_columns` and `_enqueue_sql` / default DDL column helpers if applicable without breaking subclasses that define custom column lists.
3. **`RESPQueueStoreBase` (`src/py/vertebra/db/driver/resp_queue.py`)**:
   - Include `"metadata": dict(entry.metadata)` in `_build_enqueue_args` JSON record when `entry.metadata` is non-empty (or `{}` default).
   - Update `_record_to_entry` to restore `metadata=dict(decoded.get("metadata") or {})` into `QueueEntry.metadata`.

## Edge Cases & Error Semantics

- **Backward compatibility when `metadata` is absent**: Older SQL rows with `metadata=NULL`, missing `metadata` column, or older RESP JSON records without `"metadata"` must decode to `{}` without raising.
- **`QueueExtraColumn` precedence**: When an application declares `QueueExtraColumn`, its column value overlays cleanly onto `QueueEntry.metadata`, preserving `test_companions_and_row_mapping` and Oracle extra-column tests.
- **`array_like=True` compatibility on `TaskEnvelope`**: Because `metadata` is appended at the end with `default_factory=dict`, decoding older 15-element `TaskEnvelope` msgpack payloads succeeds with `metadata={}`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/driver/test_sql_queue_base.py`**:
  - Update `_SCHEMA` to add `metadata TEXT` on `jobs` while preserving non-metadata dialect compatibility on `_BaseSqlQueueStore` (test both a table with `metadata` and a row/dialect without `metadata`).
  - Extend `test_companions_and_row_mapping` and add a `@pytest.mark.parametrize` test covering `serialize_metadata`/`parse_metadata` (`None`, `{}`, JSON string, bytes, dict) and `row_to_queue_entry` merging JSON `metadata` with `QueueExtraColumn`.
- **`src/py/tests/unit/db/adapters/redis_valkey/test_queue.py`**:
  - Add a `@pytest.mark.parametrize("mode", ["sync", "async"])` test verifying `QueueEntry.metadata` round-trips identically through `SyncRESPQueueStore` and `AsyncRESPQueueStore` and defaults to `{}` when absent.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/base.py src/py/vertebra/db/driver/sql_queue.py src/py/vertebra/db/driver/resp_queue.py src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/adapters/redis_valkey/test_queue.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/base.py src/py/vertebra/db/driver/sql_queue.py src/py/vertebra/db/driver/resp_queue.py`
- `uv run --no-sync pytest src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/adapters/redis_valkey/test_queue.py -q --tb=short`

## Acceptance Criteria

- `TaskEnvelope`, `TaskRecord`, `row_to_queue_entry`, and `RESPQueueStoreBase` round-trip arbitrary JSON-serializable `metadata` dicts cleanly and default to `{}` when omitted.
- Ruff, Mypy, and targeted pytest suites pass.

## Notes & Discoveries

- `TaskEnvelope` uses `array_like=True` and `kw_only=True`; placing `metadata` last preserves positional tuple compatibility.
- Added `has_metadata_column: bool = True` to `SqlQueueDialect` so `_BaseSqlQueueStore._select_entry_columns()` includes `metadata` by default while allowing dialects without a `metadata` column (`has_metadata_column=False`) to omit it cleanly.
- Verified with `UV_CACHE_DIR=/tmp/uv-cache` using scoped `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` (parallel workers are editing other files, so global `make lint` was not run).
