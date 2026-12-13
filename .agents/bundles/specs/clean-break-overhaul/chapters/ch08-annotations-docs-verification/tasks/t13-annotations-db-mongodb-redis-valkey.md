---
type: Task
id: "ch08:t13"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in db/adapters/mongodb, redis, and valkey"
description: "Remove from __future__ import annotations across src/py/vertebra/db/adapters/mongodb, redis, and valkey (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/mongodb/driver.py:1-11"
  - "src/py/vertebra/db/adapters/redis/driver.py:1-11"
  - "src/py/vertebra/db/adapters/valkey/driver.py:1-11"
files:
  - src/py/vertebra/db/adapters/mongodb
  - src/py/vertebra/db/adapters/redis
  - src/py/vertebra/db/adapters/valkey
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_driver.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
estimated_loc: 215
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: db-mongodb
    resource: "repo:src/py/vertebra/db/adapters/mongodb/driver.py"
    title: "MongoDB adapter package"
  - id: db-redis
    resource: "repo:src/py/vertebra/db/adapters/redis/driver.py"
    title: "Redis adapter package"
  - id: db-valkey
    resource: "repo:src/py/vertebra/db/adapters/valkey/driver.py"
    title: "Valkey adapter package"
tags:
  - annotations
  - database
  - mongodb
  - redis
  - valkey
---

# ch08:t13 — Remove Future Annotations in `db/adapters/mongodb`, `redis`, and `valkey`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `src/py/vertebra/db/adapters/mongodb/`, `src/py/vertebra/db/adapters/redis/`, and `src/py/vertebra/db/adapters/valkey/` (`#355`)[^db-mongodb][^db-redis][^db-valkey].

Out of scope: other `db/adapters/` engines and `db` core (`ch08:t11`–`ch08:t12`, `ch08:t14`–`ch08:t16`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mongodb/driver.py:1-11` — future import and MongoDB client types.
- `src/py/vertebra/db/adapters/redis/driver.py:1-11` — future import and Redis client types.
- `src/py/vertebra/db/adapters/valkey/driver.py:1-11` — future import and Valkey client types.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across `mongodb`, `redis`, and `valkey` adapters.
- Keep optional companion extension imports (`vertebra._mongodb`, `vertebra._redis`, `vertebra._valkey`) inside `if TYPE_CHECKING:` blocks and quote references to them.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `db/adapters/{mongodb,redis,valkey}` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `db/adapters/{mongodb,redis,valkey}` | All exit `0` |
| Unit suites | `mongodb/test_driver.py`, `redis_valkey/test_driver.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey
uv run --no-sync pyright src/py/vertebra/db/adapters/mongodb src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey
uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_driver.py src/py/tests/unit/db/adapters/redis_valkey/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `db/adapters/mongodb`, `redis`, and `valkey`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical adapter tests exit `0`.
