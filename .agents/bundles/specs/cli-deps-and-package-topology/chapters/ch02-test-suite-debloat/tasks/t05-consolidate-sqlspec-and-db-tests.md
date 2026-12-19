---
type: Task
id: "t05"
chapter_id: ch02-test-suite-debloat
title: "Consolidate SQLSpec adapter and DB-API/dialect/driver test matrices"
description: "Fold duplicated adapter tests from 20 sqlspec/adapters/ files into test_adapter_contract.py and parametrize test_dbapi, test_dialects, test_gcp_dialects, test_cloud_auth, and fastapi/test_plugin."
status: stable
state: completed
priority: 1
depends_on: ["t04"]
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: e053680c
claimed_by: null
claimed_at: null
estimated_loc: 240
read_set:
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:1-120"
  - "src/py/tests/unit/db/dbapi/test_dbapi.py:1-100"
files:
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py"
  - "src/py/tests/unit/db/dbapi/test_dbapi.py"
  - "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py"
  - "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py"
  - "src/py/tests/unit/db/driver/test_cloud_auth.py"
  - "src/py/tests/unit/extensions/fastapi/test_plugin.py"
tests:
  - "src/py/tests/unit/extensions/sqlspec/adapters"
  - "src/py/tests/unit/db/dbapi/test_dbapi.py"
  - "src/py/tests/unit/extensions/sqlalchemy"
---
# Consolidate SQLSpec adapter and DB-API/dialect/driver test matrices

## Objective & Scope Boundary

Move duplicated config/session/transaction/rollback/export assertions from the 20 `unit/extensions/sqlspec/adapters/test_*.py` files into `test_adapter_contract.py`, and parametrize repetitive matrices in `test_dbapi.py`, `test_dialects.py`, `test_gcp_dialects.py`, `test_cloud_auth.py`, and `fastapi/test_plugin.py`.

## Bounded Read Manifest

- `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:1-120`
- `src/py/tests/unit/db/dbapi/test_dbapi.py:1-100`

## Contracts & Edge Cases

Preserve every distinct behavioral contract and edge case; trim verbose inline `_doubles` boilerplate.

## Test Matrix

Run pytest across all consolidated SQLSpec, DB-API, SQLAlchemy, cloud auth, and FastAPI suites.

## Verification

```sh
uv run --no-sync pytest -q src/py/tests/unit/extensions/sqlspec/adapters src/py/tests/unit/db/dbapi/test_dbapi.py src/py/tests/unit/extensions/sqlalchemy src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/extensions/fastapi/test_plugin.py
```

## Acceptance Criteria

- [x] ~8,000-12,000 LOC cut across SQLSpec and DB/extension test suites with 100% pass rate.
