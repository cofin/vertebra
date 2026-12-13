---
type: Task
id: "ch08:t07"
chapter_id: ch08-annotations-docs-verification
title: "Remove remaining future annotations across vertebra/framework"
description: "Remove from __future__ import annotations from inertia, middleware, ssr, framework root modules, and ch06 split packages across src/py/vertebra/framework (#355), confirming zero matches in framework/."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch08:t05"
  - "ch08:t06"
read_set:
  - "src/py/vertebra/framework/__init__.py:1-60"
  - "src/py/vertebra/framework/inertia/_state.py:1-45"
  - "src/py/vertebra/framework/middleware/_config.py:1-50"
files:
  - src/py/vertebra/framework
tests:
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_response_content_type.py
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: fw-init
    resource: "repo:src/py/vertebra/framework/__init__.py"
    title: "Core Vertebra framework package facade"
  - id: fw-inertia
    resource: "repo:src/py/vertebra/framework/inertia/_state.py"
    title: "Inertia v3 state module"
  - id: fw-mw
    resource: "repo:src/py/vertebra/framework/middleware/_config.py"
    title: "Built-in HTTP middleware configuration module"
tags:
  - annotations
  - framework
  - inertia
  - middleware
  - ssr
---

# ch08:t07 — Remove Remaining Future Annotations Across `vertebra/framework`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from all remaining `.py` modules under `src/py/vertebra/framework/`, covering `inertia/`, `middleware/`, `ssr/`, top-level `framework/*.py` modules (`_config.py`, `_exceptions.py`, `_plugins.py`, `openapi.py`, `asyncapi.py`, `live.py`, `static.py`, `dev.py`, `vite.py`, etc.), and split `framework/app/` submodules created in `ch06` (`#355`)[^fw-init][^fw-inertia][^fw-mw].

Runs after `ch08:t05` and `ch08:t06` so the entire `src/py/vertebra/framework/` tree reaches zero occurrences.

## Bounded Read Manifest

- `src/py/vertebra/framework/__init__.py:1-60` — future import, PEP 810/562 lazy exports, and `TYPE_CHECKING` imports.
- `src/py/vertebra/framework/inertia/_state.py:1-45` — future import and Inertia state annotations.
- `src/py/vertebra/framework/middleware/_config.py:1-50` — future import and middleware configuration annotations.
- Discover every remaining file via `rg -l "from __future__ import annotations" src/py/vertebra/framework`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` from every remaining `.py` file under `src/py/vertebra/framework/`.
- Keep PEP 810 `__lazy_modules__` and PEP 562 `__getattr__` lazy exports in `src/py/vertebra/framework/__init__.py` intact; never hoist optional or cyclic imports out of `if TYPE_CHECKING:` blocks.
- Quote only `TYPE_CHECKING`-only symbols and genuine forward/self references (`UP037`).
- Keep zero inline `#` comments (`PY-02`).

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/framework` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/framework` | All exit `0` |
| Unit suites | `test_app.py`, `test_response_content_type.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/framework && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/framework
uv run --no-sync mypy src/py/vertebra/framework
uv run --no-sync pyright src/py/vertebra/framework
uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_response_content_type.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain anywhere under `src/py/vertebra/framework/`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical framework tests exit `0`.
