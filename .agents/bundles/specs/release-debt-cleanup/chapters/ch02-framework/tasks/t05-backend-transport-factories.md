---
type: Task
id: "ch02-framework:t05"
chapter_id: ch02-framework
title: "Make queue and email factories table-driven"
description: "Replace the if-ladders in QueueService._build_backend and EmailService._build_transport with module-level name-to-import-path tables and one import_string call each."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/queues/base.py::QueueService._build_backend"
  - "src/py/vertebra/framework/email/base.py::EmailService._build_transport"
files:
  - src/py/vertebra/framework/queues/base.py
  - src/py/vertebra/framework/email/base.py
tests:
  - src/py/tests/unit/framework/test_queue_plugin.py
  - src/py/tests/unit/framework/test_email_providers.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 2b11bf1c
last_reviewed_commit: null
verification_evidence: "table-driven QueueService/EmailService factories (EmailService.send kept), 65 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 2b11bf1c
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - queues
  - email
---

# Make queue and email factories table-driven

## Objective & Scope Boundary

Class `equivalent` [^scout-framework].

- `QueueService._build_backend` has two ladders, one on `QueueBackendSettings.kind` and one on the URL scheme, with a `cast` per branch. Add private `Final` mappings from kind and scheme to import path, then resolve with one `import_string` call and one `cast`.
- `memory` stays a direct `MemoryQueueBackend(...)` construction in both forms; `shm` passes `config=config` as a keyword.
- `EmailService._build_transport` gets the same treatment with a backend-to-path mapping.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/base.py::QueueService._build_backend`
- `src/py/vertebra/framework/email/base.py::EmailService._build_transport`

## Contracts & Edge Cases

- Every alias stays: `postgres` and `postgresql`; `redis` and `rediss`; `valkey` and `valkeys`; `spanner`, `spanner+googlesql`, `spangres`, `spanner+spangres`.
- An empty scheme still selects memory.
- Unknown kinds and schemes still raise `UnsupportedBackendError` with the same message text.
- Kind matching stays case-insensitive.
- `EmailService.send` stays (preserved public API). `QueueService` and `MemoryQueueBackend` stay in `queues/base.py` here; `t16` moves them under approved PA-30.

## Test Matrix

| Case | Test |
| --- | --- |
| Each kind and scheme alias builds the right backend class | `test_queue_plugin.py`; parametrize if not already |
| Unknown kind and scheme raise `UnsupportedBackendError` | `test_queue_plugin.py` |
| Each email backend builds its transport; unknown raises | `test_email_providers.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_email_providers.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- Each factory has one `import_string` call and one `cast`.
- All existing aliases resolve.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
