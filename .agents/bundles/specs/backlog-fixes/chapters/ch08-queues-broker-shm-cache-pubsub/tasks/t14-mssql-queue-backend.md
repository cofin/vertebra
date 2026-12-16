---
type: Task
id: "ch08:t14"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement MSSQLQueueBackend and register mssql:// URLs (#490)"
description: "Add MSSQLQueueBackend over Sync/AsyncMSSQLQueueStore and register mssql and sqlserver in queue backend factory and exports."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t12"
  - "ch08:t13"
read_set:
  - "src/py/vertebra/framework/queues/backends/postgres.py:95-163"
  - "src/py/vertebra/framework/queues/service/enqueue.py:33-53"
  - "src/py/vertebra/framework/queues/__init__.py:14-30"
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py:660-720"
files:
  - src/py/vertebra/framework/queues/backends/mssql.py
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
  - id: mssql-config
    resource: "repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
    title: "SQL Server adapter configuration"
tags:
  - queues
  - mssql
  - backend
  - issue-490
completed_at: 2026-12-16T22:02:46Z
blocked_reason: null
---

## Objective & Scope Boundary

Add `MSSQLQueueBackend` in `src/py/vertebra/framework/queues/backends/mssql.py` and register `mssql` and `sqlserver` in `build_backend` (`enqueue.py`) and lazy exports (`queues/__init__.py`) for issue `#490`[^enqueue-factory][^mssql-config].

Scope boundaries:
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/postgres.py:95-163` — sibling SQL backend layout
- `src/py/vertebra/framework/queues/service/enqueue.py:33-53` — `_QUEUE_BACKEND_KIND_PATHS`[^enqueue-factory]
- `src/py/vertebra/framework/queues/__init__.py:14-30` — lazy export map
- `src/py/tests/unit/framework/test_queue_backends_and_channels.py:660-720` — backend registration tests

## Contracts & Edge Cases

1. **`src/py/vertebra/framework/queues/backends/mssql.py`**:
   - Export `MSSQL_QUEUE_DDL`, `CLAIM_MSSQL_JOBS_SQL`, and `MSSQLQueueBackend(_SqlQueueBackendBase)`.
   - Accept `config`, `mssql_config: MSSQLConfig | None = None`, `driver`, `sync_driver`, `store`, `sync_store`, calling `unpack_queue_settings(...)` and checking `ensure_module("vertebra._mssql", package="vertebra-core[mssql]", extra="mssql")` when constructing from DSN.
   - Raise `ImproperConfigurationError` for empty or bare `"mssql://"` / `"sqlserver://"` URLs without a store/driver.
2. **`enqueue.py` & `queues/__init__.py`**:
   - Register `"mssql"` and `"sqlserver"` in `_QUEUE_BACKEND_KIND_PATHS` and export `MSSQLQueueBackend` from `vertebra.framework.queues`.

## Test Matrix

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py`: Add `@pytest.mark.parametrize("url", ["mssql://sa:pw@localhost/db", "sqlserver://sa:pw@localhost/db"])` tests verifying `build_backend`, bare-URL `ImproperConfigurationError`, and `MSSQLQueueBackend` enqueue/dequeue/ack/nack/retry with fake stores.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/mssql.py src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/__init__.py src/py/tests/unit/framework/test_queue_backends_and_channels.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/backends/mssql.py src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/__init__.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short`

## Acceptance Criteria

- `mssql://` and `sqlserver://` URLs construct `MSSQLQueueBackend` cleanly and pass all queue lifecycle unit tests.
- Ruff, Mypy, and targeted pytest pass.
