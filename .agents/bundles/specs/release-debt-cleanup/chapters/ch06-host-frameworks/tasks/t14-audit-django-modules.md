---
type: Task
id: "ch06-host-frameworks:t14"
chapter_id: ch06-host-frameworks
title: "Audit and cut Django service modules"
description: "Audit django tasks, cache, mail, storage, channels, and apps for R1-R5 debt and convert their lazy host binding to the shared helper."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t07"
  - "ch06-host-frameworks:t10"
read_set:
  - "src/py/vertebra/extensions/django/tasks.py"
  - "src/py/vertebra/extensions/django/cache.py"
  - "src/py/vertebra/extensions/django/mail.py"
  - "src/py/vertebra/extensions/django/storage.py"
  - "src/py/vertebra/extensions/django/channels.py"
  - "src/py/vertebra/extensions/django/apps.py"
  - "src/py/vertebra/extensions/_web/host_bind.py"
files:
  - src/py/vertebra/extensions/django/tasks.py
  - src/py/vertebra/extensions/django/cache.py
  - src/py/vertebra/extensions/django/mail.py
  - src/py/vertebra/extensions/django/storage.py
  - src/py/vertebra/extensions/django/channels.py
  - src/py/vertebra/extensions/django/apps.py
  - src/py/vertebra/extensions/django/management/commands/vertebra_worker.py
  - src/py/vertebra/extensions/django/db/backends/sqlite3/base.py
tests:
  - src/py/tests/unit/extensions/test_django_plugin.py
estimated_loc: 220
plan_revision: 1
plan_commit: 83450587
state_revision: 1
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
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - audit
  - django
---

# Audit and cut Django service modules

## Objective & Scope Boundary

The scout did not audit the bodies of `django/{tasks,cache,mail,storage,channels}.py` [^scout]. Audit them and `django/apps.py` for R1 to R4 from the root spec [^root-spec].

Six Django modules define a module `__getattr__`: `apps.py`, `tasks.py`, `cache.py`, `mail.py`, `management/commands/vertebra_worker.py`, and `db/backends/sqlite3/base.py`. Where one binds an impl class to a Django base, convert it to `_web/host_bind.py` from t07. Where it does something else, leave it and record why.

## Bounded Read Manifest

- The six service modules listed in `files`.
- `git grep -n '^def __getattr__' -- src/py/vertebra/extensions/django`.
- `_web/host_bind.py`.

## Contracts & Edge Cases

- `getattr(settings, ...)` on Django settings stays (keep list).
- Django backend hooks called by Django (`_set_autocommit`, cache `aget`, and similar) stay, even with no Vertebra caller.
- No public name or signature changes.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Tasks, cache, mail, storage, channels backends | `test_django_plugin.py` | Passes unchanged |
| Lazy names resolve and subclass Django bases | `test_django_plugin.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_django_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- Each Django module that binds a host base uses `_web/host_bind.py`.
- Each remaining probe reads a Django or user object.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
