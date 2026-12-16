---
type: Task
id: "ch08:t16"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement DuckDBQueueBackend and register duckdb:// URLs (#491)"
description: "Add DuckDBQueueBackend over Sync/AsyncDuckDBQueueStore and register duckdb in queue backend factory and exports."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t14"
  - "ch08:t15"
read_set:
  - "src/py/vertebra/framework/queues/backends/sqlite.py:1-150"
  - "src/py/vertebra/framework/queues/service/enqueue.py:33-53"
  - "src/py/vertebra/framework/queues/__init__.py:14-30"
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py:660-720"
files:
  - src/py/vertebra/framework/queues/backends/duckdb.py
  - src/py/vertebra/framework/queues/service/enqueue.py
  - src/py/vertebra/framework/queues/__init__.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: enqueue-factory
    resource: "repo:src/py/vertebra/framework/queues/service/enqueue.py::build_backend"
    title: "Queue backend kind and scheme registry"
  - id: duckdb-config
    resource: "repo:src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig"
    title: "DuckDB adapter configuration"
tags:
  - queues
  - duckdb
  - backend
  - issue-491
completed_at: 2026-12-16T22:09:34Z
blocked_reason: null
---

## Objective & Scope Boundary

Add `DuckDBQueueBackend` in `src/py/vertebra/framework/queues/backends/duckdb.py` and register `duckdb` in `build_backend` (`enqueue.py`) and lazy exports (`queues/__init__.py`) for issue `#491`[^enqueue-factory][^duckdb-config].

Scope boundaries:
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/sqlite.py:1-150` — embedded SQL backend initialization pattern
- `src/py/vertebra/framework/queues/service/enqueue.py:33-53` — `_QUEUE_BACKEND_KIND_PATHS`[^enqueue-factory]
- `src/py/vertebra/framework/queues/__init__.py:14-30` — lazy export map
- `src/py/tests/unit/framework/test_queue_backends_and_channels.py:660-720` — backend registration tests

## Contracts & Edge Cases

1. **`src/py/vertebra/framework/queues/backends/duckdb.py`**:
   - Export `DUCKDB_QUEUE_DDL` and `DuckDBQueueBackend(_SqlQueueBackendBase)`.
   - Support `duckdb:///:memory:` and `duckdb:///path/to/file.duckdb` URLs, auto-calling `ensure_schema()` lazily on first operation (sharing a single underlying driver when `:memory:` so sync/async callers see the same in-memory tables).
   - Accept `config`, `duckdb_config: DuckDBConfig | None = None`, `driver`, `sync_driver`, `store`, `sync_store`, calling `unpack_queue_settings(...)`.
2. **`enqueue.py` & `queues/__init__.py`**:
   - Register `"duckdb"` in `_QUEUE_BACKEND_KIND_PATHS` and export `DuckDBQueueBackend` from `vertebra.framework.queues`.

## Test Matrix

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py`: Add `@pytest.mark.parametrize` end-to-end tests with `duckdb:///:memory:` and `duckdb:///{tmp_path}/q.duckdb` verifying `build_backend`, `enqueue_sync`/`enqueue`, `dequeue`, `ack`, `nack`, `metadata`, `request_cancel`, and `close()`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/duckdb.py src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/__init__.py src/py/tests/unit/framework/test_queue_backends_and_channels.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/backends/duckdb.py src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/__init__.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short`

## Acceptance Criteria

- `duckdb://` URLs construct `DuckDBQueueBackend` and pass end-to-end tests on both in-memory and file-backed DuckDB stores.
- Ruff, Mypy, and targeted pytest pass.
