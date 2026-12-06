---
type: Task
id: "ch02-framework:t16"
chapter_id: ch02-framework
title: "Split queues/base.py into base, memory, and service modules"
description: "Move MemoryQueueBackend into queues/memory.py and QueueService into queues/service.py, keeping structs and the backend Protocol in queues/base.py, after the owner approves the documented path change."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch02-framework:t11"
read_set:
  - "src/py/vertebra/framework/queues/base.py"
  - "src/py/vertebra/framework/queues/__init__.py"
  - "docs/reference/queues.md"
files:
  - src/py/vertebra/framework/queues/base.py
  - src/py/vertebra/framework/queues/memory.py
  - src/py/vertebra/framework/queues/service.py
  - src/py/vertebra/framework/queues/__init__.py
  - src/py/vertebra/framework/queues/backends.py
  - src/py/vertebra/framework/queues/scheduler.py
  - src/py/vertebra/framework/queues/_asgi.py
  - src/py/vertebra/framework/queues/plugin.py
  - src/py/vertebra/framework/email/base.py
  - src/py/vertebra/framework/email/plugin.py
  - src/py/vertebra/server/lanes.py
  - src/py/vertebra/server/worker.py
  - src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
  - docs/reference/queues.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md
tests:
  - src/py/tests/unit/framework/test_queue_plugin.py
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
estimated_loc: 1270
plan_revision: 1
plan_commit: 83450587
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - framework
  - queues
  - split
  - public-change
---

# Split queues/base.py into base, memory, and service modules

## Objective & Scope Boundary

Class `behavior_change`, public: `docs/reference/queues.md` documents `vertebra.framework.queues.base.QueueService` and `MemoryQueueBackend`, and register row PA-30 covers moving them. The task stays blocked until the owner approves PA-30. The code move itself is pure [^scout-framework]. It runs last in the chapter, after `t11`, so `queues/base.py` already carries the `t05` factory table, the `t18` layout order, and the `t08` and `t09` removals.

- `queues/base.py` keeps the structs (`QueueConfig`, `QueueBackendSettings`, `TaskRetryPolicy`, `TaskEnvelope`, `DeadLetterEntry`, `CronSchedule`, and the rest) and the `QueueBackend` Protocol.
- `queues/memory.py` takes `MemoryQueueBackend`.
- `queues/service.py` takes `QueueService` and its private helpers.
- `queues/__init__.py` lazy map points at the new modules.
- Switch every importer of `QueueService` or `MemoryQueueBackend` from `queues.base` to the new module: `queues/{__init__,backends,scheduler,_asgi,plugin}.py`, `email/{base,plugin}.py`, `server/lanes.py`, `server/worker.py`, and `src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py`.
- `CHANGELOG.md`: add one entry stating that `QueueService` moves to `vertebra.framework.queues.service` and `MemoryQueueBackend` to `vertebra.framework.queues.memory`, and that `vertebra.framework.queues` names are unchanged.
- Knowledge: in `distributed-queues-and-email.md`, point the `QueueService._build_backend` source and footnote at `src/py/vertebra/framework/queues/service.py`, in present tense.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/base.py`
- `docs/reference/queues.md` (documents `queues.base.QueueService` and `queues.base.MemoryQueueBackend`)
- `git grep -n 'queues.base import' -- src/py` (the importers in `files:` are the hits that name `QueueService` or `MemoryQueueBackend`)

## Contracts & Edge Cases

- Update the two `docs/reference/queues.md` paths to the new modules in this task, and switch internal importers to the new paths. Do not re-export them from `base.py`; a re-export from `base.py` would import `service.py`, which imports `base.py`.
- Names exported from `vertebra.framework.queues` keep working through the package lazy map.
- `QueueService._build_backend` imports `MemoryQueueBackend` from `queues/memory.py`; avoid a cycle by keeping `memory.py` free of `service.py` imports.

## Test Matrix

| Case | Test |
| --- | --- |
| `vertebra.framework.queues` package names import | `test_queue_plugin.py` |
| Worker, scheduler, and backend behavior unchanged | `test_queue_worker_and_scheduler.py`, `test_queue_backends_and_channels.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- `queues/base.py` holds only structs and Protocols.
- `git grep -n 'queues.base import.*\(QueueService\|MemoryQueueBackend\)\|queues\.base\.\(QueueService\|MemoryQueueBackend\)' -- src docs .agents/bundles/knowledge` returns no hits, and `CHANGELOG.md` has the PA-30 entry.
- `make docs` resolves every `docs/reference/queues.md` path (run once before commit; outside the 60-second gate).

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
