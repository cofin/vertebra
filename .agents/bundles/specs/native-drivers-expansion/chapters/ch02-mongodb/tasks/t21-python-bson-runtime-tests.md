---
type: Task
id: "ch02-mongodb:t21"
chapter_id: ch02-mongodb
title: "Add Python BSON runtime and free-threading tests for vertebra._mongodb"
description: "Add src/py/tests/unit/db/adapters/mongodb/test_bson.py covering module flags, BSON wrappers, and codec functions, and register vertebra._mongodb in test_freethreaded_gil.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t20"
  - "ch02-mongodb:t23"
read_set:
  - "src/py/tests/unit/test_freethreaded_gil.py:18-115"
files:
  - src/py/tests/unit/db/adapters/mongodb/test_bson.py
  - src/py/tests/unit/test_freethreaded_gil.py
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_bson.py
  - src/py/tests/unit/test_freethreaded_gil.py
estimated_loc: 190
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: freethreaded-tests
    resource: src/py/tests/unit/test_freethreaded_gil.py
    title: "_GIL_EXEMPT_MODULES and _IMMUTABLE_PYCLASSES"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-02 and REQ-22 runtime surface"
tags:
  - python
  - testing
  - mongodb
  - bson
---

# t21 — Add Python BSON runtime and free-threading tests for `vertebra._mongodb`

## Objective & Scope Boundary

Add `src/py/tests/unit/db/adapters/mongodb/test_bson.py` (under the package directory whose `__init__.py` is created by `t23`) and register `vertebra._mongodb` in `src/py/tests/unit/test_freethreaded_gil.py` [^freethreaded-tests] [^root-spec]. No production code changes.

## Bounded Read Manifest

- `src/py/tests/unit/test_freethreaded_gil.py:18-115` — `_GIL_EXEMPT_MODULES`, per-engine class tuples, and `_IMMUTABLE_PYCLASSES`.

## Contracts & Edge Cases

- `test_bson.py` starts with `pytest.importorskip("vertebra._mongodb")`, uses top-level `test_*` functions with `@pytest.mark.parametrize`, no `class Test*`, and no inline `#` comments.
- Error checks compare against `vertebra._vertebra.DataError` and `ImproperConfigurationError` class identity.
- In `test_freethreaded_gil.py`, add `"vertebra._mongodb"` to `_GIL_EXEMPT_MODULES`, add a `_MONGODB_CLASSES` tuple covering all eighteen `immutable_type` classes (`SyncMongoDBClient`, `AsyncMongoDBClient`, `SyncMongoDBCursor`, `AsyncMongoDBCursor`, `SyncMongoDBRawCursor`, `AsyncMongoDBRawCursor`, `ObjectId`, `Decimal128`, `Int64`, `Int32`, `BsonBinary`, `BsonTimestamp`, `BsonRegex`, `BsonJavaScript`, `BsonSymbol`, `MinKey`, `MaxKey`, `BsonUndefined`), and extend `_IMMUTABLE_PYCLASSES` with it. Existing tests use `importorskip`, so builds without the extension skip.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Module flags | Import `vertebra._mongodb` | `GIL_USED is False`, `FREE_THREADED` is `bool`, `AWS_AUTH_COMPILED is False` |
| Module surface | Every `__all__` name | Resolves on the module |
| BSON round-trip | Twelve wrappers plus `datetime`, `UUID`, `Decimal`, `re.Pattern` | Types and values survive `encode_bson` and `decode_bson` |
| Encoded size | Empty, scalar, nested, binary documents | `bson_size(doc) == len(encode_bson(doc))` |
| Type names | Parametrized values | Expected `$type` alias |
| Negative paths | `2**63`, NUL key, depth `130`, bad `ObjectId`, bad `Decimal128`, truncated bytes | `DataError` |
| Bad UUID mode | `decode_bson(b, uuid_representation="java")` | `ImproperConfigurationError` |
| Free threading | `test_freethreaded_gil.py -k mongodb` | Passes or skips without the extension |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_bson.py src/py/tests/unit/test_freethreaded_gil.py -q --tb=short
uv run --no-sync ruff check src/py/tests/unit/db/adapters/mongodb/test_bson.py src/py/tests/unit/test_freethreaded_gil.py
uv run --no-sync mypy src/py/tests/unit/db/adapters/mongodb/test_bson.py
```

## Acceptance Criteria

- [ ] `src/py/tests/unit/db/adapters/mongodb/test_bson.py` covers module flags, every wrapper, the four functions, and negative paths.
- [ ] `test_freethreaded_gil.py` covers `vertebra._mongodb` and all eighteen immutable PyO3 classes.
- [ ] Both files pass `pytest` and `ruff check`.

[^freethreaded-tests]: `src/py/tests/unit/test_freethreaded_gil.py` — GIL exemption and immutable class tables.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-02 and REQ-22 requirements.
