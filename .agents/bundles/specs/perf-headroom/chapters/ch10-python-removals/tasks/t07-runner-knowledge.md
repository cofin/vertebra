---
type: Task
id: "perf-headroom:ch10:t07"
chapter_id: ch10-python-removals
title: Runner knowledge chapters
description: Name _instantiate_mount_runners alone where the runner and batch dispatch architecture chapters name the removed _build_mount_adapters wrapper.
status: stable
state: pending
priority: P3
verification_strategy: docs_only
worksheet_format: compact
depends_on: ["perf-headroom:ch10:t03"]
read_set:
  - .agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
files:
  - .agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
tests: []
estimated_loc: 10
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: runners
    resource: repo:.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
    title: "ASGI and WSGI runner architecture"
  - id: ffi
    resource: repo:.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
    title: "PyO3 FFI and batch dispatch architecture"
tags: [docs, knowledge, mounts]
---

# ch10:t07 — Runner Knowledge Chapters

## Objective & Scope Boundary

Two architecture chapters still name `_build_mount_adapters`, which ch10:t03 deletes.[^runners][^ffi] This task makes two text edits and nothing else. Lines that describe per-request mount calls (`run_single`, `adapter(request)`, `adapter.run(req, active_submit)`) stay: the `submit=` seam keeps those paths.

`pyo3-ffi-and-batch-dispatch.md` is also edited earlier in the stack by ch05:t12 and ch09:t19. This task rebases on their text and changes only the `_mounts.py` bullet. `asgi-and-wsgi-runners.md` already describes the landed mounted-app code, including `MiddlewareMountRunner` in `_mount_pipeline.py`; this task changes only the mounts paragraph link.

## Bounded Read Manifest

- Both chapters, read whole.

## Contracts & Edge Cases

```bash
rg -n '_build_mount_adapters' .agents/bundles/knowledge/architecture/worker
```

- `asgi-and-wsgi-runners.md`: the mounts paragraph links only `_instantiate_mount_runners`; the link text `_build_mount_adapters / _instantiate_mount_runners` becomes `_instantiate_mount_runners`.
- `pyo3-ffi-and-batch-dispatch.md`: the `_mounts.py` bullet lists `_AsgiMountRunner` and `_instantiate_mount_runners`.

## Test Matrix

| Check | Expected |
| --- | --- |
| `rg -n _build_mount_adapters .agents/bundles/knowledge/architecture/worker` | No matches |
| `flow okf validate` | No new findings in the two files |

## Verification

```bash
source .tmp/bench-env.sh
! rg -n '_build_mount_adapters' .agents/bundles/knowledge/architecture/worker
flow okf validate
```

## Acceptance Criteria

- `_build_mount_adapters` appears nowhere under `.agents/bundles/knowledge/architecture/worker`; ch10:t06 clears `worker-and-protocols.md`.
- No other line in either chapter changes.

[^runners]: repo:.agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
[^ffi]: repo:.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
