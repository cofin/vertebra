---
type: Task
id: "ch08:t22"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in extensions/django, _web, and starlette"
description: "Remove from __future__ import annotations across src/py/vertebra/extensions/{django,_web,starlette} (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/extensions/django/orm.py:1-50"
  - "src/py/vertebra/extensions/_web/wsgi_shared.py:1-50"
  - "src/py/vertebra/extensions/starlette/plugin.py:1-50"
files:
  - src/py/vertebra/extensions/django
  - src/py/vertebra/extensions/_web
  - src/py/vertebra/extensions/starlette
tests:
  - src/py/tests/unit/extensions/django/test_orm.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
estimated_loc: 215
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: ext-django
    resource: "repo:src/py/vertebra/extensions/django/orm.py"
    title: "Django extension ORM module"
  - id: ext-web
    resource: "repo:src/py/vertebra/extensions/_web/wsgi_shared.py"
    title: "Shared web extension WSGI helpers"
  - id: ext-starlette
    resource: "repo:src/py/vertebra/extensions/starlette/plugin.py"
    title: "Starlette extension plugin"
tags:
  - annotations
  - extensions
  - django
  - starlette
---

# ch08:t22 — Remove Future Annotations in `extensions/django`, `_web`, and `starlette`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/extensions/django/`, `src/py/vertebra/extensions/_web/`, and `src/py/vertebra/extensions/starlette/` (`#355`)[^ext-django][^ext-web][^ext-starlette].

Out of scope: other extension packages (`ch08:t17`–`ch08:t21`, `ch08:t23`–`ch08:t25`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/orm.py:1-50` — future import and Django `TYPE_CHECKING` types.
- `src/py/vertebra/extensions/_web/wsgi_shared.py:1-50` — future import and shared web types.
- `src/py/vertebra/extensions/starlette/plugin.py:1-50` — future import and Starlette `TYPE_CHECKING` types.
- Discover all matching `.py` files via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `django/`, `_web/`, and `starlette/`.
- Keep optional `django` and `starlette` imports inside `if TYPE_CHECKING:` blocks, quoting annotations referencing them; preserve strict cross-extension isolation (`test_import_boundaries.py`).
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `extensions/{django,_web,starlette}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `extensions/{django,_web,starlette}` | All exit `0` |
| Unit suites | `django/test_orm.py`, `starlette/test_plugin.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/extensions/django src/py/vertebra/extensions/_web src/py/vertebra/extensions/starlette && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/extensions/django src/py/vertebra/extensions/_web src/py/vertebra/extensions/starlette
uv run --no-sync mypy src/py/vertebra/extensions/django src/py/vertebra/extensions/_web src/py/vertebra/extensions/starlette
uv run --no-sync pyright src/py/vertebra/extensions/django src/py/vertebra/extensions/_web src/py/vertebra/extensions/starlette
uv run --no-sync pytest src/py/tests/unit/extensions/django/test_orm.py src/py/tests/unit/extensions/starlette/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `extensions/{django,_web,starlette}`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical Django/Starlette tests exit `0`.
