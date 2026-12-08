---
type: Task
id: "ch06-host-frameworks:t05"
chapter_id: ch06-host-frameworks
title: "Share one WSGI FastPath skeleton"
description: "Move the identical Flask and Django FastPath constructor, routes, match, wrap_wsgi, and wrap_asgi members into a new _web/wsgi_fastpath.py base class without changing status-line or query behavior."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t01"
  - "ch06-host-frameworks:t03"
read_set:
  - "src/py/vertebra/extensions/flask/fastpath.py::FastPath"
  - "src/py/vertebra/extensions/django/fastpath.py::FastPath"
  - "src/py/vertebra/extensions/django/fastpath.py::http_status_line"
files:
  - src/py/vertebra/extensions/_web/wsgi_fastpath.py
  - src/py/vertebra/extensions/flask/fastpath.py
  - src/py/vertebra/extensions/django/fastpath.py
tests:
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_django_plugin.py
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: d3003cf8
last_reviewed_commit: null
verification_evidence: "WsgiFastPathBase shared across Flask/Django with slotted _wsgi_fallback, wsgi_environ_items 24.5k ops/s (-0.41% median), 181 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: d3003cf8
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - duplication
  - flask
  - django
---

# Share one WSGI FastPath skeleton

## Objective & Scope Boundary

Flask and Django repeat the WSGI `FastPath` skeleton (scout finding 5) [^scout]. Create `_web/wsgi_fastpath.py` with `WsgiFastPathBase` holding `__init__`, `routes`, `match`, `wrap_wsgi`, and `wrap_asgi`. Both host `FastPath` classes subclass it.

`dispatch_wsgi` and `dispatch_async` stay per host in this task. Flask builds `"{n} OK"`/`"{n} ERROR"` status lines and drops the query string and headers in `dispatch_async`; unifying those is a public behavior change owned by task t25 (PA-17).

## Bounded Read Manifest

- `flask/fastpath.py::FastPath` (all members).
- `django/fastpath.py::FastPath` (all members) and `http_status_line`.

## Contracts & Edge Cases

- Django `FastPath.from_app` returns `Self | None`; Flask returns `Self`. Keep both signatures on the subclasses.
- `wrap_wsgi` falls back to a host WSGI callable that differs per host (Flask `app.wsgi_app`, Django handler). Pass or cache the fallback callable in a `__slots__` attribute on `WsgiFastPathBase` (resolved once during `__init__` or `wrap_wsgi` setup) rather than invoking a subclass hook method on every unmatched/fallback request.
- Hot path: Run `make bench-micro` before the first edit and after the last edit, and record the `wsgi_environ_items` result in `verification_evidence`. No micro case drives Flask or Django `FastPath.dispatch`, so the chapter-end `make bench-check` is the gate for that path. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the measurement.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Opt-in route via `wrap_wsgi` | both files | Same status, headers, body |
| Unmatched route falls through | both files | Host app handles it |
| `wrap_asgi` dispatch | both files | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_django_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `match`, `wrap_wsgi`, and `wrap_asgi` exist once, in `WsgiFastPathBase`, and the fallback WSGI callable is cached in a `__slots__` attribute rather than resolved per request via a subclass hook.
- Flask status lines and `dispatch_async` inputs are unchanged.
- `make bench-micro` shows no regression.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
