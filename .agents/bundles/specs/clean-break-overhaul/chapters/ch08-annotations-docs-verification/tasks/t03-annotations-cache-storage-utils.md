---
type: Task
id: "ch08:t03"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in vertebra/cache, storage, and utils"
description: "Remove from __future__ import annotations across src/py/vertebra/cache, src/py/vertebra/storage, and src/py/vertebra/utils (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/cache/_backends.py:1-50"
  - "src/py/vertebra/storage/_arrow.py:1-55"
  - "src/py/vertebra/utils/serializers/_json.py:1-50"
files:
  - src/py/vertebra/cache
  - src/py/vertebra/storage
  - src/py/vertebra/utils
tests:
  - src/py/tests/unit/cache/test_cache.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/utils/test_serializers.py
estimated_loc: 205
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: cache-backends
    resource: "repo:src/py/vertebra/cache/_backends.py"
    title: "Unified cache backend hierarchy"
  - id: storage-arrow
    resource: "repo:src/py/vertebra/storage/_arrow.py"
    title: "Object storage Arrow and Parquet codec helpers"
  - id: utils-json
    resource: "repo:src/py/vertebra/utils/serializers/_json.py"
    title: "Unified JSON serializer module"
tags:
  - annotations
  - cache
  - storage
  - utils
---

# ch08:t03 — Remove Future Annotations in `vertebra/cache`, `storage`, and `utils`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/cache/`, `src/py/vertebra/storage/` (including split `storage/_store/` package from `ch06`), and `src/py/vertebra/utils/` (`#355`)[^cache-backends][^storage-arrow][^utils-json].

Out of scope: `src/py/tests/` (owned by `ch08:t28`–`ch08:t30`).

## Bounded Read Manifest

- `src/py/vertebra/cache/_backends.py:1-50` — future import and `TYPE_CHECKING` imports.
- `src/py/vertebra/storage/_arrow.py:1-55` — future import and optional Arrow/Parquet storage imports.
- `src/py/vertebra/utils/serializers/_json.py:1-50` — future import and serializer typing.
- Discover all `.py` files carrying `from __future__ import annotations` inside the three owned directories at execution time via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across all modules in `cache/`, `storage/`, and `utils/`.
- Quote only `TYPE_CHECKING`-only names (such as optional `pyarrow`, `polars`, `numpy`, `pydantic`, or `attrs` types in `storage/_arrow.py` and `utils/serializers/`) and genuine forward/self references.
- Never hoist optional dependencies out of `if TYPE_CHECKING:` blocks (`check_extras` and startup import budget).
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`, `TC006`, and `F821`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `src/py/vertebra/{cache,storage,utils}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `src/py/vertebra/{cache,storage,utils}` | All exit `0` |
| Unit suites | `test_cache.py`, `test_storage_core_and_ranges.py`, `test_serializers.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/cache src/py/vertebra/storage src/py/vertebra/utils && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/cache src/py/vertebra/storage src/py/vertebra/utils
uv run --no-sync mypy src/py/vertebra/cache src/py/vertebra/storage src/py/vertebra/utils
uv run --no-sync pyright src/py/vertebra/cache src/py/vertebra/storage src/py/vertebra/utils
uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/utils/test_serializers.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `src/py/vertebra/cache`, `src/py/vertebra/storage`, and `src/py/vertebra/utils`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical cache/storage/serializer tests exit `0`.
