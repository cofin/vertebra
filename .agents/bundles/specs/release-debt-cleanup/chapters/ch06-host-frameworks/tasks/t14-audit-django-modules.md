---
type: Task
id: "ch06-host-frameworks:t14"
chapter_id: ch06-host-frameworks
title: "Clean up Django tasks, mail, channels, and sqlite3 backend"
description: "Remove dead priority kwarg probing and deduplicate enqueue helpers in django/tasks.py, delete write-only _fail_silently in django/mail.py, narrow msgpack decode catch in django/channels.py, and delete unreachable __getattr__ in django/db/backends/sqlite3/base.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t10"
read_set:
  - "src/py/vertebra/extensions/django/tasks.py"
  - "src/py/vertebra/extensions/django/mail.py"
  - "src/py/vertebra/extensions/django/channels.py"
  - "src/py/vertebra/extensions/django/db/backends/sqlite3/base.py"
files:
  - src/py/vertebra/extensions/django/tasks.py
  - src/py/vertebra/extensions/django/mail.py
  - src/py/vertebra/extensions/django/channels.py
  - src/py/vertebra/extensions/django/db/backends/sqlite3/base.py
tests:
  - src/py/tests/unit/extensions/test_django_plugin.py
estimated_loc: 140
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: 2445d595
last_reviewed_commit: null
verification_evidence: "django tasks/mail/channels/sqlite3 cleaned (EmailService.send kept), 157 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: 2445d595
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

# Clean up Django tasks, mail, channels, and sqlite3 backend

## Objective & Scope Boundary

Apply the targeted R1-R4 cuts verified across the Django service modules [^scout] [^root-spec]. `django/cache.py`, `django/storage.py`, `django/apps.py`, and `django/management/commands/vertebra_worker.py` are clean and stay untouched. Class: `equivalent`. Requirements: R1-R4.

## Bounded Read Manifest

- `django/tasks.py:62-68,121-122,170,182,200-315,330-345`: dead `_accepts_kwarg` and `_enqueue_*_accepts_priority` flags/branches, backend attribute access, duplicate enqueue setup/finalization, and record lookup.
- `django/mail.py:209,371`: dead write-only `self._fail_silently` (and kept `self._service.send(...)` at `:371`).
- `django/channels.py:166`: broad `except Exception:` around `decode_msgpack(payload)`.
- `django/db/backends/sqlite3/base.py:24-29`: unreachable `__getattr__` for `"DjangoSQLiteDatabaseWrapper"`.

## Contracts & Edge Cases

- `django/tasks.py:62-68,121-122,170,182,200-315,330-345`: delete dead `_accepts_kwarg` and the `_enqueue_*_accepts_priority` flags/branches (`QueueService` never accepts `priority`); read `self._queue_service.backend` directly; extract non-I/O `_prepare_enqueue` and `_finalize_enqueue` (~50-line deduplication) plus `_lookup_record`.
- `django/mail.py:209`: delete dead write-only `self._fail_silently`. Keep `self._service.send(...)` at `:371` because `EmailService.send` is kept.
- `django/channels.py:166`: narrow `except Exception:` around `decode_msgpack(payload)` to `except (ValueError, TypeError):`.
- `django/db/backends/sqlite3/base.py:24-29`: delete the unreachable `__getattr__` for `"DjangoSQLiteDatabaseWrapper"`.
- `getattr(settings, ...)` on Django settings and Django backend hooks called by Django (`_set_autocommit`, cache `aget`, and similar) stay on the keep list.
- No public name or signature changes.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Tasks enqueue, aenqueue, and record lookup | `test_django_plugin.py` | Passes unchanged |
| Mail backend send and channels msgpack decode | `test_django_plugin.py` | Passes unchanged |
| SQLite3 Django backend import and usage | `test_django_plugin.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_django_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `_accepts_kwarg`, `_enqueue_*_accepts_priority`, write-only `self._fail_silently`, and the unreachable `sqlite3/base.py::__getattr__` are removed.
- `django/channels.py` catches `(ValueError, TypeError)` around `decode_msgpack(payload)`.
- The Verification commands pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
