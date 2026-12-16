---
type: Task
id: "ch08:t21"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Wire SharedQueueBackend capacity, slot_bytes, and payload spill (#494)"
description: "Configure SharedQueueBackend capacity, slot_bytes, and spill_dir from QueueConfig/QueueBackendSettings and shm:// URL query parameters."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t20"
read_set:
  - "src/py/vertebra/framework/queues/backends/core.py:53-105"
  - "src/py/vertebra/framework/queues/service/enqueue.py:232-258"
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py:400-520"
files:
  - src/py/vertebra/framework/queues/backends/core.py
  - src/py/vertebra/framework/queues/service/enqueue.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 95
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: shm-backend
    resource: "repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend"
    title: "SharedQueueBackend initialization and ring properties"
  - id: enqueue-factory
    resource: "repo:src/py/vertebra/framework/queues/service/enqueue.py::build_backend"
    title: "Queue backend factory"
tags:
  - queues
  - shm
  - spill
  - issue-494
completed_at: 2026-12-16T22:37:04Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete GitHub issue `#494` by wiring configurable `capacity`, `slot_bytes`, and `spill_dir` from `QueueConfig` (`shm://name?capacity=...&slot_bytes=...&spill_dir=...`) and `QueueBackendSettings` through `SharedQueueBackend` and `build_backend`[^shm-backend][^enqueue-factory].

Scope boundaries:
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/core.py:53-105` — `SharedQueueBackend.__init__` and `ring` property[^shm-backend]
- `src/py/vertebra/framework/queues/service/enqueue.py:232-258` — `build_backend`[^enqueue-factory]
- `src/py/tests/unit/framework/test_queue_backends_and_channels.py:400-520` — `SharedQueueBackend` tests

## Contracts & Edge Cases

1. **`SharedQueueBackend` (`src/py/vertebra/framework/queues/backends/core.py`)**:
   - Change `SharedQueueBackend.__init__` defaults to `capacity: int | None = None`, `slot_bytes: int | None = None`, and `spill_dir: str | None = None` so omitted kwargs do not shadow `QueueBackendSettings` or `shm://` URL query parameters.
   - Resolve `capacity`, `slot_bytes`, and `spill_dir` in precedence order: explicit kwargs -> `QueueBackendSettings` fields -> `shm://` URL query parameters -> defaults (`4096`, `8192`, `None`).
   - Validate positive integer `capacity` and `slot_bytes` (raising `ValueError` on invalid query strings or non-positive bounds) and pass them to `SharedQueue(self._ring_name, capacity=self._capacity, slot_bytes=self._slot_bytes, spill_dir=self._spill_dir)`.
2. **`build_backend` (`src/py/vertebra/framework/queues/service/enqueue.py`)**:
   - Construct `SharedQueueBackend(config=effective_config)` cleanly for both `shm://...` URLs and `QueueBackendSettings(kind="shm", capacity=..., slot_bytes=...)`.

## Test Matrix

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py`: Add `@pytest.mark.parametrize` tests verifying custom `capacity`/`slot_bytes` via `shm://...?capacity=64&slot_bytes=512` and `QueueBackendSettings(kind="shm", ...)`, plus end-to-end `enqueue`/`dequeue`/`ack`/`get_task` round-trips for task payloads above `8192` bytes (for example `32 KiB`).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/core.py src/py/vertebra/framework/queues/service/enqueue.py src/py/tests/unit/framework/test_queue_backends_and_channels.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/backends/core.py src/py/vertebra/framework/queues/service/enqueue.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short`

## Acceptance Criteria

- `SharedQueueBackend` honors configurable `capacity`, `slot_bytes`, and `spill_dir` and round-trips jobs larger than `8192` bytes.
- Ruff, Mypy, and targeted pytest pass.
