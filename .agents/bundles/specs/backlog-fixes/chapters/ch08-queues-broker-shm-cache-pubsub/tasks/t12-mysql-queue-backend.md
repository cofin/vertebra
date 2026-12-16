---
type: Task
id: "ch08:t12"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement MySQLQueueBackend and register mysql:// and mariadb:// URLs (#475)"
description: "Add MySQLQueueBackend over Sync/AsyncMySQLQueueStore and register mysql and mariadb in queue backend factory and exports."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t10"
  - "ch08:t11"
read_set:
  - "src/py/vertebra/framework/queues/backends/postgres.py:95-163"
  - "src/py/vertebra/framework/queues/service/enqueue.py:33-53"
  - "src/py/vertebra/framework/queues/__init__.py:14-30"
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py:660-720"
files:
  - src/py/vertebra/framework/queues/backends/mysql.py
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
  - id: pg-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend"
    title: "Reference SQL queue backend"
  - id: enqueue-factory
    resource: "repo:src/py/vertebra/framework/queues/service/enqueue.py::build_backend"
    title: "Queue backend kind and scheme registry"
tags:
  - queues
  - mysql
  - mariadb
  - backend
  - issue-475
completed_at: 2026-12-16T21:58:21Z
blocked_reason: null
---

## Objective & Scope Boundary

Add `MySQLQueueBackend` in `src/py/vertebra/framework/queues/backends/mysql.py` and register `mysql` and `mariadb` in `build_backend` (`enqueue.py`) and lazy exports (`queues/__init__.py`) for issue `#475`[^pg-backend][^enqueue-factory].

Scope boundaries:
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/postgres.py:95-163` — `PostgreSQLQueueBackend` pattern[^pg-backend]
- `src/py/vertebra/framework/queues/service/enqueue.py:33-53` — `_QUEUE_BACKEND_KIND_PATHS` and `_QUEUE_BACKEND_SCHEME_PATHS`[^enqueue-factory]
- `src/py/vertebra/framework/queues/__init__.py:14-30` — lazy export map
- `src/py/tests/unit/framework/test_queue_backends_and_channels.py:660-720` — backend construction tests

## Contracts & Edge Cases

1. **`src/py/vertebra/framework/queues/backends/mysql.py`**:
   - Define `MYSQL_QUEUE_DDL`, `CLAIM_MYSQL_JOBS_SQL`, and `MySQLQueueBackend(_SqlQueueBackendBase)`.
   - Accept `config`, `mysql_config: MySQLConfig | None = None`, `driver: AsyncMySQLDriver | None = None`, `sync_driver: SyncMySQLDriver | None = None`, `store: AsyncMySQLQueueStore | None = None`, and `sync_store: SyncMySQLQueueStore | None = None`, calling `unpack_queue_settings(...)`.
   - When constructing from DSN without injected drivers/stores, verify `ensure_module("vertebra._mysql", package="vertebra-core[mysql]", extra="mysql")` and reject bare `"mysql://"` / `"mariadb://"` DSNs with `ImproperConfigurationError`.
2. **`enqueue.py` & `queues/__init__.py`**:
   - Register `"mysql"` and `"mariadb"` in `_QUEUE_BACKEND_KIND_PATHS` (and inherited `_QUEUE_BACKEND_SCHEME_PATHS`).
   - Export `MySQLQueueBackend` from `vertebra.framework.queues`.

## Test Matrix

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py`: Add `@pytest.mark.parametrize("url", ["mysql://user:pw@localhost/db", "mariadb://user:pw@localhost/db"])` tests verifying `build_backend`, `MySQLQueueBackend` construction with injected stores/drivers, bare-URL `ImproperConfigurationError`, and `enqueue`/`dequeue`/`ack`/`nack`/`cancel_task`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/mysql.py src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/__init__.py src/py/tests/unit/framework/test_queue_backends_and_channels.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/backends/mysql.py src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/__init__.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short`

## Acceptance Criteria

- `mysql://` and `mariadb://` URLs resolve to `MySQLQueueBackend` via `build_backend` and support the full `QueueBackend` lifecycle.
- Ruff, Mypy, and targeted pytest pass.

## Notes & Discoveries

- `QueueBackendSettings.kind` in `src/py/vertebra/framework/queues/base.py` does not yet list `"mysql"` or `"mariadb"` in its `Literal[...]` annotation (outside `ch08:t12` owned files); `build_backend` resolves both kinds at runtime, while static type checkers require a cast when constructing `QueueBackendSettings` with `"mysql"` or `"mariadb"`.
- Unit tests verify `MySQLQueueBackend` construction, missing `vertebra._mysql` checks, bare/memory DSN rejection, `build_backend` resolution, and lifecycle operations over `StatefulAsyncQueueStore` and un-connected `AsyncMySQLDriver`/`SyncMySQLDriver` instances; live MySQL/MariaDB server conformance runs remain for database integration verification.
- `_SqlQueueBackendBase.nack` in `src/py/vertebra/framework/queues/backends/sql.py` computes `retry_delay_s=delay_seconds or 1.0`, so `delay_seconds=0.0` falls back to `1.0`s (`delay_seconds=0.001` was used in the unit retry check).
- Full `make lint` was not run because `make lint` auto-fixes across the repository and races with concurrent `ch08:t09` edits in `sql.py`/`memory.py`; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, `check_extras.py`, `check_package_metadata.py`, and `pytest` on all owned files and tests passed.
