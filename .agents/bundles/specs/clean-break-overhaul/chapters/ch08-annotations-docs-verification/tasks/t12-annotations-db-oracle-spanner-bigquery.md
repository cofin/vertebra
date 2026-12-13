---
type: Task
id: "ch08:t12"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in db/adapters/oracle, spanner, and bigquery"
description: "Remove from __future__ import annotations across src/py/vertebra/db/adapters/oracle, spanner, and bigquery (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/oracle/core.py:1-50"
  - "src/py/vertebra/db/adapters/spanner/config.py:1-50"
  - "src/py/vertebra/db/adapters/bigquery/config.py:1-50"
files:
  - src/py/vertebra/db/adapters/oracle
  - src/py/vertebra/db/adapters/spanner
  - src/py/vertebra/db/adapters/bigquery
tests:
  - src/py/tests/unit/db/adapters/oracle/test_core.py
  - src/py/tests/unit/db/adapters/spanner/test_config.py
  - src/py/tests/unit/db/adapters/bigquery/test_config.py
estimated_loc: 190
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: db-oracle
    resource: "repo:src/py/vertebra/db/adapters/oracle/core.py"
    title: "Oracle adapter package"
  - id: db-spanner
    resource: "repo:src/py/vertebra/db/adapters/spanner/config.py"
    title: "Cloud Spanner adapter package"
  - id: db-bigquery
    resource: "repo:src/py/vertebra/db/adapters/bigquery/config.py"
    title: "BigQuery adapter package"
tags:
  - annotations
  - database
  - oracle
  - spanner
  - bigquery
---

# ch08:t12 — Remove Future Annotations in `db/adapters/oracle`, `spanner`, and `bigquery`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/db/adapters/oracle/`, `src/py/vertebra/db/adapters/spanner/`, and `src/py/vertebra/db/adapters/bigquery/` (`#355`)[^db-oracle][^db-spanner][^db-bigquery].

Out of scope: other `db/adapters/` engines and `db` core (`ch08:t11`, `ch08:t13`–`ch08:t16`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/oracle/core.py:1-50` — future import and Oracle client types.
- `src/py/vertebra/db/adapters/spanner/config.py:1-50` — future import and Spanner config types.
- `src/py/vertebra/db/adapters/bigquery/config.py:1-50` — future import and BigQuery config types.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/bigquery`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `oracle`, `spanner`, and `bigquery` adapters.
- Keep optional companion extension imports (`vertebra._oracle`, `vertebra._spanner`, `vertebra._bigquery`, `pyarrow`) inside `if TYPE_CHECKING:` blocks and quote references to them.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `db/adapters/{oracle,spanner,bigquery}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `db/adapters/{oracle,spanner,bigquery}` | All exit `0` |
| Unit suites | `oracle/test_core.py`, `spanner/test_config.py`, `bigquery/test_config.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/bigquery && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/bigquery
uv run --no-sync mypy src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/bigquery
uv run --no-sync pyright src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/bigquery
uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_core.py src/py/tests/unit/db/adapters/spanner/test_config.py src/py/tests/unit/db/adapters/bigquery/test_config.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `db/adapters/oracle`, `spanner`, and `bigquery`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical adapter unit tests exit `0`.
