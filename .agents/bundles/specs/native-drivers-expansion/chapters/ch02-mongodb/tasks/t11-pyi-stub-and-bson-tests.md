---
type: Task
id: "ch02-mongodb:t11"
chapter_id: ch02-mongodb
title: "Author fail-loud vertebra/_mongodb.pyi stub and BSON runtime unit tests"
description: "Create src/py/vertebra/_mongodb.pyi matching every _mongodb export, build the debug extension, verify via mypy.stubtest, and add unit tests in test_mongodb_bson.py."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t10"
read_set:
  - "src/py/vertebra/_redis.pyi:1-100"
  - "src/py/vertebra/db/arrow.py:1-50"
files:
  - src/py/vertebra/_mongodb.pyi
tests:
  - src/py/tests/unit/db/test_mongodb_bson.py
estimated_loc: 210
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: redis-stub
    resource: src/py/vertebra/_redis.pyi
    title: "PEP 561 fail-loud native stub template"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-05 stubtest parity and REQ-22 BSON surface"
tags:
  - python
  - typing
  - stubs
  - mongodb
  - bson
---

# t11 — Author fail-loud `vertebra/_mongodb.pyi` stub and BSON runtime unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/_mongodb.pyi` covering every symbol exported by `vertebra._mongodb`, build the debug extension with maturin, verify exact signature parity using `mypy.stubtest`, and add Python unit tests in `src/py/tests/unit/db/test_mongodb_bson.py` [^redis-stub] [^root-spec]. Do not edit `Makefile` (`t21`) or adapter Python modules (`t13`–`t16`).

## Bounded Read Manifest

- `src/py/vertebra/_redis.pyi:1-100` — `@final`, `Final[bool] = False`, `__all__`, and `Awaitable[...]` stub conventions.
- `src/py/vertebra/db/arrow.py:1-50` — `ArrowCursor` type import path for stub annotations.

## Contracts & Edge Cases

- Declare module constants: `__version__: str`, `FREE_THREADED: bool`, `GIL_USED: Final[bool] = False`, `AWS_AUTH_COMPILED: bool`.
- Declare sorted `__all__` matching `src/rs/vertebra-mongodb/src/lib.rs` exactly.
- Declare `encode_bson`, `decode_bson`, `bson_size`, and `bson_type_name` using PEP 604 unions and built-in `dict`/`list`/`tuple` types.
- Mark every PyO3 class `@final` (`ObjectId`, `Decimal128`, `Int64`, `Int32`, `BsonBinary`, `BsonTimestamp`, `BsonRegex`, `BsonJavaScript`, `BsonSymbol`, `MinKey`, `MaxKey`, `BsonUndefined`, `SyncMongoDBCursor`, `AsyncMongoDBCursor`, `SyncMongoDBRawCursor`, `AsyncMongoDBRawCursor`, `SyncMongoDBClient`, `AsyncMongoDBClient`).
- Match parameter names, default `= ...` markers, and `@overload` annotations for `raw: Literal[True]` / `Literal[False]` on `run_cursor_command`, `aggregate`, and `find` so static type checkers narrow cursor types cleanly.
- In `src/py/tests/unit/db/test_mongodb_bson.py`, follow repository testing style: top-level `test_*` functions, `@pytest.mark.parametrize` (no `class Test*`, no inline `#` comments), checking canonical `vertebra._vertebra.DataError` and `ImproperConfigurationError` class identity.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Module flags | Import `vertebra._mongodb` | `GIL_USED is False`, `isinstance(FREE_THREADED, bool)`, `AWS_AUTH_COMPILED is False` |
| Stub parity | `mypy.stubtest vertebra._mongodb` | Exit `0` with zero missing or mismatched signatures |
| BSON round-trip | All 12 wrapper classes plus stdlib `datetime`, `UUID`, `Decimal`, `re.Pattern` | Exact types and values round-trip via `encode_bson` / `decode_bson` |
| Encoded size | Empty, scalar, nested, and binary docs | `bson_size(doc) == len(encode_bson(doc))` |
| Type classification | `@pytest.mark.parametrize` across all BSON value kinds | `bson_type_name` returns canonical MongoDB `$type` alias |
| Negative paths | `2**63`, NUL key, depth `130`, bad `ObjectId`, bad `Decimal128`, truncated bytes | Raises canonical `vertebra._vertebra.DataError` |
| Static checkers | `ruff check`, `mypy`, `pyright` on stub and test file | Exit `0` |

## Verification

```bash
# Build and install debug vertebra._mongodb extension into active venv
uv run --no-sync maturin develop --uv -m src/rs/vertebra-mongodb/Cargo.toml

# Run fail-loud stubtest against built extension
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._mongodb

# Run BSON and runtime export unit tests
uv run --no-sync pytest src/py/tests/unit/db/test_mongodb_bson.py -q --tb=short

# Run Ruff and type checks on touched files
uv run --no-sync ruff check src/py/vertebra/_mongodb.pyi src/py/tests/unit/db/test_mongodb_bson.py
uv run --no-sync mypy src/py/vertebra/_mongodb.pyi src/py/tests/unit/db/test_mongodb_bson.py
```

## Acceptance Criteria

- [ ] `mypy.stubtest vertebra._mongodb` passes with zero errors or allowlist suppressions.
- [ ] `test_mongodb_bson.py` verifies `GIL_USED is False`, all 12 BSON wrappers, `encode_bson`, `decode_bson`, `bson_size`, `bson_type_name`, and negative error paths.
- [ ] Python files contain zero inline `#` comments and pass `ruff check` and `mypy`.

[^redis-stub]: `src/py/vertebra/_redis.pyi` — PEP 561 fail-loud stub template.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-05 and REQ-22 requirements.
