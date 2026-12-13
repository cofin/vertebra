---
type: Task
id: "ch05:t17"
chapter_id: ch05-dead-code-and-dedup
title: "Extract shared SHM ring wakeup and CAS primitives into framework/queues/_shm_ops.py"
description: "Create src/py/vertebra/framework/queues/_shm_ops.py holding the four SharedQueue primitives shared by framework/queues/backends.py and extensions/litestar/queues/shm_backend.py (emit_ring_wakeup, drain_ring_wakeups, cas_record_update, cas_delete_fenced_record), and update SharedQueueBackend to delegate to it."
worksheet_format: full
status: stable
state: in_progress
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/queues/backends.py:49-165"
  - "src/py/vertebra/framework/queues/backends.py:555-630"
  - "src/py/vertebra/framework/queues/backends.py:830-865"
  - "src/py/vertebra/extensions/litestar/queues/shm_backend.py:1240-1400"
files:
  - src/py/vertebra/framework/queues/_shm_ops.py
  - src/py/vertebra/framework/queues/backends.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 150
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch05
claimed_at: 2026-12-13T05:21:00Z
commit: null
sources:
  - id: fw-queue-backends
    resource: "repo:src/py/vertebra/framework/queues/backends.py::SharedQueueBackend"
    title: "Framework SharedQueueBackend"
  - id: litestar-shm-queue
    resource: "repo:src/py/vertebra/extensions/litestar/queues/shm_backend.py::_SharedQueueBackendImpl"
    title: "Litestar SHM queue backend duplicating SHM wakeup and CAS loops"
tags:
  - queues
  - shm
  - deduplication
---

# ch05:t17 — Extract Shared SHM Ring Wakeup and CAS Primitives into `framework/queues/_shm_ops.py`

## Objective & Scope Boundary

Create `src/py/vertebra/framework/queues/_shm_ops.py` hosting strictly the four `SharedQueue` primitives duplicated between `framework/queues/backends.py` and `extensions/litestar/queues/shm_backend.py` (`emit_ring_wakeup`, `drain_ring_wakeups`, `cas_record_update`, and `cas_delete_fenced_record`), and update `src/py/vertebra/framework/queues/backends.py::SharedQueueBackend` to delegate to it[^fw-queue-backends][^litestar-shm-queue].

Do not move Litestar-only `ctrl:epoch` helpers (`notify_worker_control`/`wait_for_worker_control`) or `asyncio.Event`-vs-`ring.wait` wakeup racing into `_shm_ops.py`; those exist only in `extensions/litestar/queues/shm_backend.py` and stay local there. Do not touch `extensions/litestar/queues/` in this task (`ch05:t18` trims Litestar queue wrappers onto `_shm_ops.py` and `_sql.py` in Step 2). Keep `_shm_ops.py` free of any `litestar_queues` imports.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends.py:49-165`, `555-630`, and `830-865` — `SharedQueueBackend` CAS lease/identity loops and `_emit_wakeup` / `_drain_wakeups` helpers.
- `src/py/vertebra/extensions/litestar/queues/shm_backend.py:1240-1400` — Litestar `reset_identity`, `_emit_wakeup`, `_drain_wakeups`, and `_cas_task_record` to share.

## Symbol & Signature Contracts

- **`src/py/vertebra/framework/queues/_shm_ops.py`**:
  - `__all__ = ("cas_delete_fenced_record", "cas_record_update", "drain_ring_wakeups", "emit_ring_wakeup")`
  - `emit_ring_wakeup(ring: SharedQueue) -> None` — pushes `b"\x01"` into `ring`, falling back to `ring.wake(False)` on `OverflowError`.
  - `drain_ring_wakeups(ring: SharedQueue) -> None` — pops until `ring.pop() is None`.
  - `cas_record_update[T](ring: SharedQueue, rec_key: str, *, decode: Callable[[bytes], T], encode: Callable[[T], bytes], mutate: Callable[[T], bool], max_attempts: int = 4) -> T | None` — bounded CAS read-modify-write loop over `SharedQueue` records.
  - `cas_delete_fenced_record(ring: SharedQueue, rec_key: str, *, matches: Callable[[bytes], bool] | None = None) -> bool` — reads `ring.get_record(rec_key)` and atomically clears it via `ring.cas_record(rec_key, raw, None)` when `raw is not None` and `(matches is None or matches(raw))`.
- **`src/py/vertebra/framework/queues/backends.py`**:
  - Delegate `SharedQueueBackend`'s `_emit_wakeup`, `_drain_wakeups`, and fenced record/identity CAS updates and deletions to `emit_ring_wakeup`, `drain_ring_wakeups`, `cas_record_update`, and `cas_delete_fenced_record` in `framework/queues/_shm_ops.py`.
  - Preserve `__all__` and all `SharedQueueBackend` methods and signatures.

## Edge Cases & Error Semantics

- `emit_ring_wakeup` catches `OverflowError` when the wakeup ring is full and calls `ring.wake(False)` so consumers still wake.
- `cas_record_update` returns `None` immediately when the record is missing or `mutate(decoded)` returns `False`, and retries up to `max_attempts` on concurrent CAS contention.
- `cas_delete_fenced_record` returns `False` when the record is absent, `matches(raw)` returns `False`, or `cas_record` detects a concurrent modification.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/framework/test_queue_backends_and_channels.py` with tests covering:
  - `emit_ring_wakeup` (including full-ring `OverflowError` fallback to `wake(False)`) and `drain_ring_wakeups`.
  - `cas_record_update` success, `mutate -> False` abort, missing-key return, and contention retry.
  - `cas_delete_fenced_record` owner-fence acceptance, fence mismatch rejection, and missing-key return.
  - Existing `SharedQueueBackend` enqueue/dequeue/ack/nack/identity/lease tests passing unchanged.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/queues/_shm_ops.py src/py/vertebra/framework/queues/backends.py src/py/tests/unit/framework/test_queue_backends_and_channels.py
uv run --no-sync mypy src/py/vertebra/framework/queues/_shm_ops.py src/py/vertebra/framework/queues/backends.py
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short
```

## Acceptance Criteria

- [ ] `framework/queues/_shm_ops.py` exports only `emit_ring_wakeup`, `drain_ring_wakeups`, `cas_record_update`, and `cas_delete_fenced_record` with zero `litestar_queues` imports or Litestar-only `ctrl:epoch` helpers.
- [ ] `src/py/vertebra/framework/queues/backends.py::SharedQueueBackend` delegates to `_shm_ops.py`.
- [ ] `ruff`, `mypy`, and `test_queue_backends_and_channels.py` pass cleanly.

## Notes & Discoveries

- Keeping `_shm_ops.py` under `framework/queues/` guarantees `extensions/litestar/queues/shm_backend.py` can import it in `ch05:t18` without touching `extensions/litestar/queues/backend.py`.
