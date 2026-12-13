---
type: Task
id: "ch08:t20"
chapter_id: ch08-annotations-docs-verification
title: "Remove remaining future annotations across vertebra/extensions/sqlspec"
description: "Remove from __future__ import annotations from _driver, provider, proxy (including ch06 split), native.py, plugin.py, and remaining files across src/py/vertebra/extensions/sqlspec (#355)."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch08:t17"
  - "ch08:t18"
  - "ch08:t19"
read_set:
  - "src/py/vertebra/extensions/sqlspec/native.py:1-55"
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:1-55"
  - "src/py/vertebra/extensions/sqlspec/storage.py:1-50"
files:
  - src/py/vertebra/extensions/sqlspec
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
estimated_loc: 160
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: sqlspec-native
    resource: "repo:src/py/vertebra/extensions/sqlspec/native.py"
    title: "Route-scoped native SQLSpecPlugin"
  - id: sqlspec-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/base.py"
    title: "SQLSpec base sync and async drivers"
  - id: sqlspec-storage
    resource: "repo:src/py/vertebra/extensions/sqlspec/storage.py"
    title: "SQLSpec object storage backend"
tags:
  - annotations
  - sqlspec
  - plugin
---

# ch08:t20 — Remove Remaining Future Annotations Across `vertebra/extensions/sqlspec`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from all remaining `.py` modules under `src/py/vertebra/extensions/sqlspec/` (`_driver/`, `provider/`, `proxy/` split from `ch06`, `native.py`, `plugin.py`, `storage.py`, `store.py`, `events.py`, `cli.py`, `_leases.py`, `_litestar.py`, `_reconcile.py`, `adapters/__init__.py`, and `__init__.py`) (`#355`)[^sqlspec-native][^sqlspec-driver][^sqlspec-storage].

Runs after `ch08:t17`–`ch08:t19` so the entire `extensions/sqlspec/` tree reaches zero occurrences.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/native.py:1-55` — future import and route-scoped `SQLSpecPlugin` typing.
- `src/py/vertebra/extensions/sqlspec/_driver/base.py:1-55` — future import and `return_format`/`json_decode_mode` typing.
- `src/py/vertebra/extensions/sqlspec/storage.py:1-50` — future import and storage backend typing.
- Discover every remaining file via `rg -l "from __future__ import annotations" src/py/vertebra/extensions/sqlspec`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` from all remaining modules under `extensions/sqlspec/`.
- Preserve `test_native_sqlspec_import_closure_has_no_litestar_modules`: never hoist `litestar` or optional `sqlspec` types out of `if TYPE_CHECKING:`.
- Verify `SQLSpecPlugin` DI type-injection annotations still resolve at runtime when inspecting handler signatures on Python 3.12+.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/extensions/sqlspec` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/extensions/sqlspec` | All exit `0` |
| Unit suite | `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py` | Passes cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/extensions/sqlspec && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain anywhere under `src/py/vertebra/extensions/sqlspec/`.
- [ ] `ruff check`, `mypy`, `pyright`, and `test_native_sqlspec_plugin.py` exit `0`.
