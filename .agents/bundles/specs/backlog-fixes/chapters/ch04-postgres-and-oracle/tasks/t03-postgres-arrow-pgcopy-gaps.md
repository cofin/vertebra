---
type: Task
id: "ch04:t03"
chapter_id: ch04-postgres-and-oracle
title: "Close Postgres Arrow and PGCOPY conversion gaps (#455)"
description: "Complete missing PostgreSQL scalar/array/temporal/numeric type encoders and decoders in vertebra-postgres Arrow schema, builder, and binary COPY import pipelines while preserving precision, timezone metadata, and nullability."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-postgres/src/arrow/schema.rs:215-365"
  - "src/rs/vertebra-postgres/src/arrow/builder.rs:760-900"
  - "src/rs/vertebra-postgres/src/arrow/import/plan.rs:613-750"
  - "src/rs/vertebra-postgres/src/arrow/import/plan.rs:900-1135"
  - "src/py/tests/unit/db/adapters/postgres/test_copy.py:55-125"
files:
  - src/rs/vertebra-postgres/src/arrow/schema.rs
  - src/rs/vertebra-postgres/src/arrow/builder.rs
  - src/rs/vertebra-postgres/src/arrow/import/plan.rs
tests:
  - src/py/tests/unit/db/adapters/postgres/test_copy.py
  - src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: pg-arrow-schema
    resource: repo:src/rs/vertebra-postgres/src/arrow/schema.rs::PostgresArrowSchema.from_columns
    title: "PostgreSQL lossless Arrow schema resolver"
  - id: pg-arrow-builder
    resource: repo:src/rs/vertebra-postgres/src/arrow/builder.rs
    title: "PostgreSQL RecordBatch Arrow builder"
  - id: pg-arrow-import
    resource: repo:src/rs/vertebra-postgres/src/arrow/import/plan.rs::PostgresArrowImportPlan
    title: "Arrow-to-PGCOPY binary import compiler"
tags:
  - postgres
  - arrow
  - pgcopy
completed_at: 2026-12-16T01:16:36Z
blocked_reason: null
---

# Task ch04:t03 — Close Postgres Arrow and PGCOPY conversion gaps (#455)

## Objective & Scope Boundary

Close remaining PostgreSQL scalar, temporal, numeric, and array Arrow export/import and binary `COPY` conversion gaps in `schema.rs`[^pg-arrow-schema], `builder.rs`[^pg-arrow-builder], and `import/plan.rs`[^pg-arrow-import], preserving precision, timezone metadata, and nullability across round-trips. Covers GitHub issue `#455` only.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/arrow/schema.rs:215-365` (`resolve_base_type`)
- `src/rs/vertebra-postgres/src/arrow/builder.rs:760-900` (`from_field`, `prepare_cell`)
- `src/rs/vertebra-postgres/src/arrow/import/plan.rs:613-750` (`validate_import_target_oid`, `validate_arrow_timezone`)
- `src/rs/vertebra-postgres/src/arrow/import/plan.rs:900-1135` (`compile_field_importer`)
- `src/py/tests/unit/db/adapters/postgres/test_copy.py:55-125`

## Contracts & Edge Cases

- Align `schema.rs` and `builder.rs` with `import/plan.rs` for all documented PostgreSQL types:
  - Support `TIMESTAMPTZ` / `TIMESTAMP` timezone metadata preservation across Arrow `Timestamp` and `pg-timestamp`/`pg-timestamptz` structs, `TIME` microsecond precision, `NUMERIC` scale/precision via `Decimal128`/`Decimal256`/`Utf8`, and `OID`/`XID`/`CID`/`REGPROC` unsigned 32-bit arrays and scalars.
  - Handle nested domain-over-scalar and domain-over-array OIDs in `validate_import_target_oid` and `compile_field_importer` without dropping `postgres.base_oid` or nullability (`nullable = true`).
  - Handle `LargeString`/`StringView` and `LargeBinary`/`BinaryView` alongside `List`/`LargeList` in ordinary array binary `COPY` import (`compile_field_importer`), plus empty arrays and all-`NULL` batches with zero schema drift.
  - Preserve strict rejection of unsupported anonymous binary `record` (OID 2249), `box` (OID 603), and sub-microsecond `Timestamp(Nanosecond)` truncation.

## Test Matrix

- Add Rust unit tests in `src/rs/vertebra-postgres/src/arrow/` covering round-trip schema + batch + binary `COPY` fidelity across scalar, temporal with timezone, `NUMERIC` precision, domain, and array/all-`NULL` columns.
- Extend `src/py/tests/unit/db/adapters/postgres/test_copy.py` and `src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py` with `@pytest.mark.parametrize` round-trip tests verifying precision, timezone metadata, and nullability.

## Verification

```bash
make dev-ext EXT=postgres && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres arrow && uv run --no-sync ruff check src/py/tests/unit/db/adapters/postgres/test_copy.py src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py && uv run --no-sync mypy src/py/tests/unit/db/adapters/postgres/test_copy.py src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_copy.py src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py -q --tb=short
```

## Acceptance Criteria

- Issue `#455` criteria pass: Arrow export/import and binary `COPY` handle documented scalar and array types cleanly while preserving precision, timezone metadata, and nullability.
- `make dev-ext EXT=postgres`, Rust `arrow` tests, `ruff`, `mypy`, `test_copy.py`, and `test_arrow_streams.py` pass.
