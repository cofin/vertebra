---
type: Task
id: "ch08:t24"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in extensions/alchemy and apex"
description: "Remove from __future__ import annotations across src/py/vertebra/extensions/alchemy and src/py/vertebra/extensions/apex (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/extensions/alchemy/cache.py:1-55"
  - "src/py/vertebra/extensions/apex/bridge.py:1-50"
files:
  - src/py/vertebra/extensions/alchemy
  - src/py/vertebra/extensions/apex
tests:
  - src/py/tests/unit/extensions/alchemy/test_cache.py
  - src/py/tests/unit/extensions/apex/test_apex.py
estimated_loc: 190
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: ext-alchemy
    resource: "repo:src/py/vertebra/extensions/alchemy/cache.py"
    title: "Advanced Alchemy cache extension"
  - id: ext-apex
    resource: "repo:src/py/vertebra/extensions/apex/bridge.py"
    title: "Oracle APEX and ORDS bridge extension"
tags:
  - annotations
  - extensions
  - alchemy
  - apex
---

# ch08:t24 — Remove Future Annotations in `extensions/alchemy` and `apex`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/extensions/alchemy/` and `src/py/vertebra/extensions/apex/` (`#355`)[^ext-alchemy][^ext-apex].

Out of scope: other extension packages (`ch08:t17`–`ch08:t23`, `ch08:t25`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/alchemy/cache.py:1-55` — future import and SQLAlchemy/Advanced Alchemy types.
- `src/py/vertebra/extensions/apex/bridge.py:1-50` — future import and ORDS/APEX types.
- Discover all matching `.py` files via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `alchemy/` and `apex/`.
- Keep optional `advanced_alchemy` and `sqlalchemy` imports inside `if TYPE_CHECKING:` blocks, quoting annotations referencing them.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `extensions/{alchemy,apex}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `extensions/{alchemy,apex}` | All exit `0` |
| Unit suites | `alchemy/test_cache.py`, `apex/test_apex.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/extensions/alchemy src/py/vertebra/extensions/apex && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/extensions/alchemy src/py/vertebra/extensions/apex
uv run --no-sync mypy src/py/vertebra/extensions/alchemy src/py/vertebra/extensions/apex
uv run --no-sync pyright src/py/vertebra/extensions/alchemy src/py/vertebra/extensions/apex
uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_cache.py src/py/tests/unit/extensions/apex/test_apex.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `extensions/alchemy` and `extensions/apex`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical Alchemy/APEX tests exit `0`.
