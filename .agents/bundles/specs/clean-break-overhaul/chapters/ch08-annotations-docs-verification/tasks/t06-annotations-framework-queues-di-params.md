---
type: Task
id: "ch08:t06"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in framework/queues, di, and params"
description: "Remove from __future__ import annotations across src/py/vertebra/framework/queues, src/py/vertebra/framework/di, and src/py/vertebra/framework/params (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/framework/queues/base.py:1-55"
  - "src/py/vertebra/framework/di/_context.py:1-50"
  - "src/py/vertebra/framework/params/_request.py:1-50"
files:
  - src/py/vertebra/framework/queues
  - src/py/vertebra/framework/di
  - src/py/vertebra/framework/params
tests:
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: fw-queues
    resource: "repo:src/py/vertebra/framework/queues/base.py"
    title: "Framework distributed queues base protocols and models"
  - id: fw-di
    resource: "repo:src/py/vertebra/framework/di/_context.py"
    title: "Framework DI v3 runtime context"
  - id: fw-params
    resource: "repo:src/py/vertebra/framework/params/_request.py"
    title: "Framework parameter extraction package"
tags:
  - annotations
  - framework
  - queues
  - di
  - params
---

# ch08:t06 — Remove Future Annotations in `framework/queues`, `di`, and `params`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/framework/queues/` (including split `queues/service/` from `ch06` and `_shm_ops.py` from `ch05`), `src/py/vertebra/framework/di/`, and `src/py/vertebra/framework/params/` (`#355`)[^fw-queues][^fw-di][^fw-params].

Out of scope: `framework/auth`, `security`, `email` (`ch08:t05`) and remaining `framework/` root modules (`ch08:t07`).

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/base.py:1-55` — future import, `TYPE_CHECKING` imports, and queue backend annotations.
- `src/py/vertebra/framework/di/_context.py:1-50` — future import and DI container typing.
- `src/py/vertebra/framework/params/_request.py:1-50` — future import and `Request` typing.
- Discover all `.py` files carrying `from __future__ import annotations` inside the three owned directories at execution time via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across all modules in `framework/queues/`, `framework/di/`, and `framework/params/`.
- Quote only `TYPE_CHECKING`-only names and genuine forward/self references; preserve Valkey queue backend isolation from `vertebra.framework.queues.redis` (`test_import_boundaries.py`).
- Verify `typing.get_type_hints` and DI/parameter introspection still resolve every runtime and quoted annotation cleanly on Python 3.12+.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/framework/{queues,di,params}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/framework/{queues,di,params}` | All exit `0` |
| Unit suites | `test_di_context.py`, `test_params.py`, `test_queue_backends_and_channels.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/framework/queues src/py/vertebra/framework/di src/py/vertebra/framework/params && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/framework/queues src/py/vertebra/framework/di src/py/vertebra/framework/params
uv run --no-sync mypy src/py/vertebra/framework/queues src/py/vertebra/framework/di src/py/vertebra/framework/params
uv run --no-sync pyright src/py/vertebra/framework/queues src/py/vertebra/framework/di src/py/vertebra/framework/params
uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `framework/queues`, `framework/di`, and `framework/params`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical DI/params/queues unit tests exit `0`.
