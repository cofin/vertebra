---
type: Task
id: "ch05:t18"
chapter_id: ch05-dead-code-and-dedup
title: "Trim duplicate extensions/litestar/queues/ wrappers onto framework/queues/"
description: "Delegate duplicated SHM ring wakeup/drain and CAS helpers in extensions/litestar/queues/shm_backend.py onto framework/queues/_shm_ops.py (keeping Litestar-only ctrl:epoch and wait_for_wakeups local) and trim duplicated AsyncQueueStore helpers in extensions/litestar/queues/backend.py onto framework/queues/_sql.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t17"
read_set:
  - "src/py/vertebra/framework/queues/_shm_ops.py:1-120"
  - "src/py/vertebra/framework/queues/_sql.py:1-140"
  - "src/py/vertebra/extensions/litestar/queues/shm_backend.py:1240-1400"
  - "src/py/vertebra/extensions/litestar/queues/backend.py:330-505"
  - "src/py/vertebra/extensions/litestar/queues/_time.py:1-27"
  - "src/py/tests/unit/extensions/litestar/test_queues.py:1445-1470"
files:
  - src/py/vertebra/extensions/litestar/queues/shm_backend.py
  - src/py/vertebra/extensions/litestar/queues/backend.py
  - src/py/vertebra/extensions/litestar/queues/_time.py
tests:
  - src/py/tests/unit/extensions/litestar/test_queues.py
  - src/py/tests/unit/extensions/litestar/test_mcp.py
estimated_loc: 200
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 629a95a7
sources:
  - id: litestar-shm-queue
    resource: "repo:src/py/vertebra/extensions/litestar/queues/shm_backend.py::_SharedQueueBackendImpl"
    title: "Litestar SHM queue backend"
  - id: litestar-store-queue
    resource: "repo:src/py/vertebra/extensions/litestar/queues/backend.py::StoreQueueBackend"
    title: "Litestar store queue backend"
  - id: fw-shm-ops
    resource: "repo:src/py/vertebra/framework/queues/backends.py::SharedQueueBackend"
    title: "Shared framework SHM queue primitives"
tags:
  - queues
  - litestar
  - deduplication
---

# ch05:t18 — Trim Duplicate `extensions/litestar/queues/` Wrappers onto `framework/queues/`

## Objective & Scope Boundary

Trim duplicated SHM ring wakeup/drain and CAS record mechanics in `extensions/litestar/queues/shm_backend.py` onto `framework/queues/_shm_ops.py` and trim duplicated `AsyncQueueStore` attempt-resolution, status/release fallback, and payload helpers in `extensions/litestar/queues/backend.py` onto `framework/queues/_sql.py`[^litestar-shm-queue][^litestar-store-queue][^fw-shm-ops].

Keep Litestar-only `ctrl:epoch` worker control (`notify_worker_control`, `wait_for_worker_control`) and local-event `wait_for_wakeups` racing local to `extensions/litestar/queues/shm_backend.py`. Preserve every public export in `extensions/litestar/queues/__init__.py` (`DITaskDependencyProvider`, `SharedExecutionBackend`, `SharedQueueBackend`, `SharedQueueBackendConfig`, `StoreQueueBackend`, `StoreQueueBackendConfig`, `create_shm_queue_config`, `create_sqlspec_queue_config`, `create_store_queue_config`), all `litestar-queues` `BaseQueueBackend` / `BaseExecutionBackend` contracts, and the import-isolation invariant verified by `src/py/tests/unit/extensions/litestar/test_queues.py:1453` (`import vertebra.extensions.litestar.queues.shm_backend` must NEVER import `vertebra.extensions.litestar.queues.backend`).

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/_shm_ops.py` — Shared `emit_ring_wakeup`, `drain_ring_wakeups`, `cas_record_update`, and `cas_delete_fenced_record` primitives from `ch05:t17`.
- `src/py/vertebra/framework/queues/_sql.py:1-140` — Shared SQL queue store helpers (`pop_dead_letter_entry`, `error_type_and_message`, etc.).
- `src/py/vertebra/extensions/litestar/queues/shm_backend.py:1240-1400` — Identity CAS, `_emit_wakeup`, `_drain_wakeups`, and `_cas_task_record`.
- `src/py/vertebra/extensions/litestar/queues/backend.py:330-505` — `claim_task`, `complete_task`, `fail_task`, `touch_heartbeats`, and `null_heartbeats`.
- `src/py/vertebra/extensions/litestar/queues/_time.py:1-27` — Time normalization helpers (keep `_utc_now` hook in `shm_backend.py` compatible with `src/py/tests/unit/extensions/litestar/test_queues.py:1577`).
- `src/py/tests/unit/extensions/litestar/test_queues.py:1445-1470` — Import-isolation test.

## Contracts & Edge Cases

- **`extensions/litestar/queues/shm_backend.py`**:
  - Delegate `_emit_wakeup`, `_drain_wakeups`, `reset_identity`, and `_cas_task_record` to `emit_ring_wakeup`, `drain_ring_wakeups`, `cas_delete_fenced_record`, and `cas_record_update` from `vertebra.framework.queues._shm_ops`.
  - Keep `notify_worker_control`, `wait_for_worker_control` (`ctrl:epoch`), and `wait_for_wakeups` (`self._notification_event` vs `ring.wait` race, calling `drain_ring_wakeups(ring)`) local to `shm_backend.py`.
  - Keep module-level `_utc_now` in `shm_backend.py` intact so `monkeypatch.setattr("vertebra.extensions.litestar.queues.shm_backend._utc_now", ...)` in `src/py/tests/unit/extensions/litestar/test_queues.py:1577` passes unchanged.
  - Keep zero imports from `vertebra.extensions.litestar.queues.backend`.
- **`extensions/litestar/queues/backend.py`**:
  - Extract duplicated attempt resolution (`expected_retry_count + 1` vs `get_entry`) into a single helper and reuse `pop_dead_letter_entry` / `error_type_and_message` from `vertebra.framework.queues._sql` where `StoreQueueBackend` duplicates `AsyncQueueStore` interactions.
  - Keep `DITaskDependencyProvider` and `StoreQueueBackend` public interfaces unchanged.
- **`extensions/litestar/queues/_time.py`**:
  - Reuse `_ensure_utc` / `_parse_dt` cleanly with zero inline comments and tight docstrings.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Full Litestar queues & SHM suite | `src/py/tests/unit/extensions/litestar/test_queues.py` | All SHM wakeup, control-epoch, adaptive clamping, `StoreQueueBackend`, `DITaskDependencyProvider`, and `shm_backend` import-isolation tests pass. |
| Litestar MCP queue integration | `src/py/tests/unit/extensions/litestar/test_mcp.py` | `DITaskDependencyProvider` and `create_shm_queue_config` integration tests pass. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/litestar/queues/
uv run --no-sync mypy src/py/vertebra/extensions/litestar/queues/
uv run --no-sync pytest src/py/tests/unit/extensions/litestar/test_queues.py src/py/tests/unit/extensions/litestar/test_mcp.py -q --tb=short
```

## Acceptance Criteria

- [x] `extensions/litestar/queues/shm_backend.py` delegates SHM wakeup/drain and CAS loops to `framework/queues/_shm_ops.py`, keeps Litestar-only `ctrl:epoch` and `wait_for_wakeups` local, and keeps `backend` unloaded on import.
- [x] `extensions/litestar/queues/backend.py` trims duplicated `AsyncQueueStore` wrappers onto `framework/queues/_sql.py`.
- [x] `ruff`, `mypy`, `test_queues.py`, and `test_mcp.py` pass cleanly.

## Notes & Discoveries

Task failures arrive as strings and this adapter has no dead-letter pop operation. Share result decoding and preserve binary data. Release a later attempt when the requested attempt changes during fallback claim.
