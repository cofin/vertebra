---
type: Task
id: "ch06-host-frameworks:t25"
chapter_id: ch06-host-frameworks
title: "Unify Flask fast-path dispatch with Django"
description: "Move dispatch_wsgi and dispatch_async onto the shared WSGI base so Flask uses http_status_line and passes query string and headers, as approved under PA-17."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch06-host-frameworks:t05"
  - "ch06-host-frameworks:t22"
  - "ch06-host-frameworks:t23"
  - "ch06-host-frameworks:t27"
read_set:
  - "src/py/vertebra/extensions/_web/wsgi_fastpath.py::WsgiFastPathBase"
  - "src/py/vertebra/extensions/flask/fastpath.py::FastPath.dispatch_wsgi"
  - "src/py/vertebra/extensions/flask/fastpath.py::FastPath.dispatch_async"
  - "src/py/vertebra/extensions/django/fastpath.py::FastPath.dispatch_wsgi"
  - "src/py/vertebra/extensions/django/fastpath.py::FastPath.dispatch_async"
  - "src/py/vertebra/extensions/django/fastpath.py::http_status_line"
files:
  - src/py/vertebra/extensions/_web/wsgi_fastpath.py
  - src/py/vertebra/extensions/flask/fastpath.py
  - src/py/vertebra/extensions/django/fastpath.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_django_plugin.py
estimated_loc: 160
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: 3e47ca0c
last_reviewed_commit: null
verification_evidence: "PA-17 Flask/Django WSGI+ASGI dispatch unified on WsgiFastPathBase, wsgi_environ_items 24.5k ops/s, 183 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: 3e47ca0c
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
  - public-api
  - pa-17
  - hot-path
---

# Unify Flask fast-path dispatch with Django

## Objective & Scope Boundary

Implements register row PA-17 (scout finding 5, class `behavior_change`, public) [^scout] [^root-spec].

- Flask `FastPath.dispatch_wsgi` builds `"{n} OK"` or `"{n} ERROR"`. Move `django/fastpath.py::http_status_line` into `_web/wsgi_fastpath.py` and use it for both hosts, so Flask sends `"404 Not Found"` style lines.
- Flask `FastPath.dispatch_async` builds `Request.from_parts(method=..., path=..., body=...)` and drops the query string and headers. Use the Django path, which passes both.
- Move the shared `dispatch_wsgi` and `dispatch_async` bodies onto `WsgiFastPathBase` with one host hook for the view call.

## Bounded Read Manifest

- The symbols in `read_set`.
- Flask tests asserting status-line text: `git grep -n '" OK\|ERROR"' -- src/py/tests/unit/extensions/test_flask_plugin.py`.

## Contracts & Edge Cases

- `start_response.send_raw_response` fast arm stays for both hosts.
- `http_status_line` is public in `django/fastpath.py`. Keep it importable from there by importing it into that module and leaving it in `django.fastpath.__all__`.
- Add one `CHANGELOG.md` entry naming PA-17.
- Hot path: Run `make bench-micro` before the first edit and after the last edit, and record the `wsgi_environ_items` result in `verification_evidence`. No micro case drives Flask or Django `FastPath.dispatch`, so the chapter-end `make bench-check` is the gate for that path. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the measurement.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Flask view returning 404 via WSGI fastpath | `test_flask_plugin.py` (write first) | Status line `404 Not Found` |
| Flask async view reads query param and header | `test_flask_plugin.py` (write first) | Values reach the view |
| Django WSGI and ASGI paths | `test_django_plugin.py` | Pass unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_django_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `dispatch_wsgi` and `dispatch_async` exist once, on `WsgiFastPathBase`.
- New Flask tests pass.
- `make bench-micro` shows no regression.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
