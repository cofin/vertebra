---
type: Task
id: "ch10:t13"
chapter_id: ch10-framework-server-security-storage
title: "Wire tracemalloc heap snapshot payload in ZPagesRegistry and worker dispatch (#522)"
description: "Add opt-in tracemalloc Python heap snapshot capture to ZPagesRegistry and dispatch /debug/pprof/heap requests from vertebra-http through ZPAGES_HANDLER_ID with zero overhead when disabled."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch10:t07"
  - "ch10:t12"
read_set:
  - "src/py/vertebra/server/platform.py:290-365"
  - "src/py/vertebra/server/platform.py:476-508"
  - "src/py/vertebra/server/dispatch/batch.py:100-140"
  - "src/py/tests/unit/server/test_platform.py:1-140"
files:
  - src/py/vertebra/server/platform.py
  - src/py/vertebra/server/worker/runner.py
tests:
  - src/py/tests/unit/server/test_platform.py
  - src/py/tests/unit/server/test_worker.py
estimated_loc: 115
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: zpages-reg
    resource: "repo:src/py/vertebra/server/platform.py::ZPagesRegistry"
    title: "ZPagesRegistry diagnostic payload handlers"
  - id: batch-zpages
    resource: "repo:src/py/vertebra/server/dispatch/batch.py"
    title: "Worker ZPAGES_HANDLER_ID request handling"
tags:
  - server
  - profiling
  - diagnostics
  - issue-522
completed_at: 2026-12-17T01:27:00Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the Python worker portion of GitHub issue `#522` by adding opt-in `tracemalloc` heap snapshot collection in `ZPagesRegistry` (`src/py/vertebra/server/platform.py`) and routing `/debug/pprof/heap` worker queries in `src/py/vertebra/server/dispatch/batch.py`[^zpages-reg][^batch-zpages].

Scope boundaries:
- Do not modify Rust `profile.rs` or `intercepts.rs` (owned by `ch10:t12`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/server/platform.py:290-365`, `476-508` — diagnostic payload builders and `ZPagesRegistry.handle_zpage`[^zpages-reg]
- `src/py/vertebra/server/dispatch/batch.py:100-140` — `_ZPAGES_HANDLER_ID` dispatch[^batch-zpages]
- `src/py/tests/unit/server/test_platform.py:1-140` — `ZPagesRegistry` unit tests

## Contracts & Edge Cases

- **`ZPagesRegistry.get_heap_payload(self, *, top_n: int = 20, enable_if_inactive: bool = False)` (`src/py/vertebra/server/platform.py`)**:
  - When `tracemalloc.is_tracing()` is already active, capture `tracemalloc.take_snapshot()` statistics (`lineno`, top `top_n` allocations with `size_bytes`, `count`, `traceback`) plus `current_bytes` and `peak_bytes` from `tracemalloc.get_traced_memory()`.
  - When `tracemalloc` is inactive and `enable_if_inactive=False`, report `"tracemalloc_active": False` along with GC/object summary (`gc.get_count()`, `sys.getallocatedblocks()`) so disabled endpoints incur zero `tracemalloc` overhead; when `enable_if_inactive=True` (opt-in query `?capture=1` or profile-enabled worker flag), start `tracemalloc` cleanly without failing if already started.
  - Wire `"/debug/pprof/heap"` inside `ZPagesRegistry.handle_zpage` and worker `ZPAGES_HANDLER_ID` dispatch in `src/py/vertebra/server/dispatch/batch.py`.

## Test Matrix

- **`src/py/tests/unit/server/test_platform.py`**:
  - Verify `ZPagesRegistry.handle_zpage("/debug/pprof/heap")` returns `200` JSON with `tracemalloc_active: False` when `tracemalloc` is off, and captures live `top_allocations` + `current_bytes` + `peak_bytes` when `tracemalloc` is active or `enable_if_inactive=True`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/server/platform.py src/py/vertebra/server/dispatch/batch.py src/py/tests/unit/server/test_platform.py`
- `uv run --no-sync mypy src/py/vertebra/server/platform.py src/py/vertebra/server/dispatch/batch.py`
- `uv run --no-sync pytest src/py/tests/unit/server/test_platform.py -q --tb=short`

## Acceptance Criteria

- `ZPagesRegistry` and worker `ZPAGES_HANDLER_ID` dispatch serve structured Python heap snapshots on `/debug/pprof/heap`.
- `tracemalloc` stays inactive by default (`0` runtime overhead when profiling is disabled).
- Ruff, Mypy, and `test_platform.py` pass.

## Notes & Discoveries

- Worker `_ZPAGES_HANDLER_ID` dispatch executes in `Worker._handle_zpage_request` (`src/py/vertebra/server/worker/runner.py`), which now forwards `req.query` alongside `req.path` to `ZPagesRegistry.handle_zpage(path, query=query)`.
- Added `ZPagesRegistry.get_heap_payload` and `enable_heap_capture: bool = False` on `ZPagesRegistry` and `ZPagesConfig` so `tracemalloc` remains inactive by default with zero overhead until enabled via `?capture=1` or configuration.
