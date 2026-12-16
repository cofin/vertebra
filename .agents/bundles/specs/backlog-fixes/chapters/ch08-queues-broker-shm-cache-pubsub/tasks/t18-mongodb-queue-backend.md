---
type: Task
id: "ch08:t18"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement MongoDBQueueBackend and register mongodb:// and mongodb+srv:// URLs (#492)"
description: "Add MongoDBQueueBackend over Sync/AsyncMongoDBQueueStore and register mongodb and mongodb+srv in queue backend factory and exports."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t16"
  - "ch08:t17"
read_set:
  - "src/py/vertebra/framework/queues/backends/sql.py:143-225"
  - "src/py/vertebra/framework/queues/service/enqueue.py:33-53"
  - "src/py/vertebra/framework/queues/__init__.py:14-30"
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py:660-720"
files:
  - src/py/vertebra/framework/queues/backends/mongodb.py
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
  - id: mongo-config
    resource: "repo:src/py/vertebra/db/adapters/mongodb/config.py::MongoDBConfig"
    title: "MongoDB adapter configuration"
tags:
  - queues
  - mongodb
  - backend
  - issue-492
completed_at: 2026-12-16T22:13:59Z
blocked_reason: null
---

## Objective & Scope Boundary

Add `MongoDBQueueBackend` in `src/py/vertebra/framework/queues/backends/mongodb.py` and register `mongodb` and `mongodb+srv` in `build_backend` (`enqueue.py`) and lazy exports (`queues/__init__.py`) for issue `#492`[^enqueue-factory][^mongo-config].

Scope boundaries:
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/sql.py:143-225` — `_SqlQueueBackendBase` store delegation contract
- `src/py/vertebra/framework/queues/service/enqueue.py:33-53` — `_QUEUE_BACKEND_KIND_PATHS` and `_QUEUE_BACKEND_SCHEME_PATHS`[^enqueue-factory]
- `src/py/vertebra/framework/queues/__init__.py:14-30` — lazy export map
- `src/py/tests/unit/framework/test_queue_backends_and_channels.py:660-720` — backend registration tests

## Contracts & Edge Cases

1. **`src/py/vertebra/framework/queues/backends/mongodb.py`**:
   - Define `MongoDBQueueBackend(_SqlQueueBackendBase)` accepting `config`, `mongodb_config: MongoDBConfig | None = None`, `driver: AsyncMongoDBDriver | None = None`, `sync_driver: SyncMongoDBDriver | None = None`, `store: AsyncMongoDBQueueStore | None = None`, `sync_store: SyncMongoDBQueueStore | None = None`.
   - Call `ensure_module("vertebra._mongodb", package="vertebra-core[mongodb]", extra="mongodb")` when constructing from DSN without injected drivers/stores, and raise `ImproperConfigurationError` on empty or bare `"mongodb://"` / `"mongodb+srv://"` URLs.
2. **`enqueue.py` & `queues/__init__.py`**:
   - Register `"mongodb"` in `_QUEUE_BACKEND_KIND_PATHS`, add `"mongodb+srv"` in `_QUEUE_BACKEND_SCHEME_PATHS`, and export `MongoDBQueueBackend` from `vertebra.framework.queues`.

## Test Matrix

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py`: Add `@pytest.mark.parametrize("url", ["mongodb://localhost:27017/app", "mongodb+srv://cluster.example/app"])` tests verifying `build_backend`, bare-URL `ImproperConfigurationError`, and `MongoDBQueueBackend` queue operations via injected stores.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/mongodb.py src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/__init__.py src/py/tests/unit/framework/test_queue_backends_and_channels.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/backends/mongodb.py src/py/vertebra/framework/queues/service/enqueue.py src/py/vertebra/framework/queues/__init__.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short`

## Acceptance Criteria

- `mongodb://` and `mongodb+srv://` URLs construct `MongoDBQueueBackend` via `build_backend` and pass queue unit tests.
- Ruff, Mypy, and targeted pytest pass.
