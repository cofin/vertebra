---
type: Task
id: "ch08:t25"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in extensions/sqlalchemy, broker, and _storage_common.py"
description: "Remove from __future__ import annotations across src/py/vertebra/extensions/sqlalchemy, src/py/vertebra/extensions/broker, and src/py/vertebra/extensions/_storage_common.py (#355)."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/async_adapter.py:1-50"
  - "src/py/vertebra/extensions/broker/dbrpc.py:1-50"
  - "src/py/vertebra/extensions/_storage_common.py:1-45"
files:
  - src/py/vertebra/extensions/sqlalchemy
  - src/py/vertebra/extensions/broker
  - src/py/vertebra/extensions/_storage_common.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/broker/test_transport.py
estimated_loc: 150
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: ext-sqlalchemy
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/async_adapter.py"
    title: "SQLAlchemy async adapter extension"
  - id: ext-broker
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py"
    title: "Broker DBRPC extension"
  - id: ext-storage-common
    resource: "repo:src/py/vertebra/extensions/_storage_common.py"
    title: "Shared extension storage helpers"
tags:
  - annotations
  - extensions
  - sqlalchemy
  - broker
---

# ch08:t25 — Remove Future Annotations in `extensions/sqlalchemy`, `broker`, and `_storage_common.py`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/extensions/sqlalchemy/`, `src/py/vertebra/extensions/broker/`, and `src/py/vertebra/extensions/_storage_common.py` (`#355`)[^ext-sqlalchemy][^ext-broker][^ext-storage-common].

Together with `ch08:t17`–`ch08:t24`, this leaves zero occurrences anywhere in `src/py/vertebra/extensions/`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/async_adapter.py:1-50` — future import and SQLAlchemy `TYPE_CHECKING` types.
- `src/py/vertebra/extensions/broker/dbrpc.py:1-50` — future import and broker RPC types.
- `src/py/vertebra/extensions/_storage_common.py:1-45` — future import and shared storage types.
- Discover all matching `.py` files via `rg -l`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `sqlalchemy/`, `broker/`, and `_storage_common.py`.
- Keep optional `sqlalchemy` and `alembic` imports inside `if TYPE_CHECKING:` blocks, quoting annotations referencing them.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `extensions/sqlalchemy`, `extensions/broker`, `_storage_common.py` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `extensions/sqlalchemy`, `extensions/broker`, `_storage_common.py` | All exit `0` |
| Unit suites | `sqlalchemy/test_dialects.py`, `broker/test_transport.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/extensions/sqlalchemy src/py/vertebra/extensions/broker src/py/vertebra/extensions/_storage_common.py && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy src/py/vertebra/extensions/broker src/py/vertebra/extensions/_storage_common.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy src/py/vertebra/extensions/broker src/py/vertebra/extensions/_storage_common.py
uv run --no-sync pyright src/py/vertebra/extensions/sqlalchemy src/py/vertebra/extensions/broker src/py/vertebra/extensions/_storage_common.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_dialects.py src/py/tests/unit/extensions/broker/test_transport.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `extensions/sqlalchemy`, `extensions/broker`, and `_storage_common.py`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical SQLAlchemy/broker tests exit `0`.
