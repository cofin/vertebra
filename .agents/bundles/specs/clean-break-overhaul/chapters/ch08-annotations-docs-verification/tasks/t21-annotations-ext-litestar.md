---
type: Task
id: "ch08:t21"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in vertebra/extensions/litestar"
description: "Remove from __future__ import annotations across src/py/vertebra/extensions/litestar (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/extensions/litestar/plugin.py:1-55"
  - "src/py/vertebra/extensions/litestar/store.py:1-50"
files:
  - src/py/vertebra/extensions/litestar
tests:
  - src/py/tests/unit/extensions/litestar/test_plugin.py
estimated_loc: 225
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: ext-litestar
    resource: "repo:src/py/vertebra/extensions/litestar/plugin.py"
    title: "Litestar framework extension plugin"
tags:
  - annotations
  - extensions
  - litestar
---

# ch08:t21 — Remove Future Annotations in `vertebra/extensions/litestar`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/extensions/litestar/` (`#355`)[^ext-litestar].

Out of scope: sibling framework extensions (`ch08:t22`–`ch08:t25`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/litestar/plugin.py:1-55` — future import and Litestar `TYPE_CHECKING` types.
- `src/py/vertebra/extensions/litestar/store.py:1-50` — future import and store adapter typing.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" src/py/vertebra/extensions/litestar`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `extensions/litestar/`.
- Keep optional `litestar`, `litestar_vite`, `litestar_queues`, `litestar_security`, `litestar_email`, and `litestar_mcp` types inside `if TYPE_CHECKING:` blocks and quote annotations referencing them; preserve cross-extension isolation (`test_import_boundaries.py`).
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/extensions/litestar` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/extensions/litestar` | All exit `0` |
| Unit suite | `src/py/tests/unit/extensions/litestar/test_plugin.py` | Passes cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/extensions/litestar && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/extensions/litestar
uv run --no-sync mypy src/py/vertebra/extensions/litestar
uv run --no-sync pyright src/py/vertebra/extensions/litestar
uv run --no-sync pytest src/py/tests/unit/extensions/litestar/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `src/py/vertebra/extensions/litestar/`.
- [ ] `ruff check`, `mypy`, `pyright`, and `test_plugin.py` exit `0`.
