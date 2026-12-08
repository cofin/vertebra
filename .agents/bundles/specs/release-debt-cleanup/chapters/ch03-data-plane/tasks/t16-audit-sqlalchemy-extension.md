---
type: Task
id: "ch03-data-plane:t16"
chapter_id: ch03-data-plane
title: "Cut over-checks and duplication in SQLAlchemy extension"
description: "Delete dead code in dialects/spanner.py, narrow exception handling and attribute reads in dialects/mysql.py, drop ensure_module/getattr probes in alembic/hooks.py, type alembic/ops.py, and deduplicate types.py helpers."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/mysql.py"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/ops.py"
  - "src/py/vertebra/extensions/sqlalchemy/types.py"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/spanner.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/mysql.py
  - src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py
  - src/py/vertebra/extensions/sqlalchemy/alembic/ops.py
  - src/py/vertebra/extensions/sqlalchemy/types.py
tests:
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
estimated_loc: 120
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: d1a5a1ea
last_reviewed_commit: null
verification_evidence: "SQLAlchemy spanner/mysql/alembic/types cleaned, 376 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: d1a5a1ea
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: sa-types
    resource: src/py/vertebra/extensions/sqlalchemy/types.py
    title: "SQLAlchemy column types"
tags:
  - sqlalchemy
  - over-check
  - duplication
---

# Cut over-checks and duplication in SQLAlchemy extension

## Objective & Scope Boundary

Apply concrete R1–R5 cuts across the five SQLAlchemy extension files with confirmed debt[^scout][^root-spec]. The remaining ten SQLAlchemy files (`__init__.py`, `dialects/__init__.py`, `async_adapter.py`, `alembic/impl.py`, and the other six dialect modules) are clean and out of scope here. `dialects/_base.py` belongs to `t06`; `extensions/sqlalchemy/pool.py` belongs to `t01` and `t26`. Class: `equivalent` or `behavior_change`, internal.

## Bounded Read Manifest

- `extensions/sqlalchemy/dialects/spanner.py:36`: dead `_GRPC_UNAVAILABLE_CODE`.
- `extensions/sqlalchemy/dialects/mysql.py:51-52,64,72`: `_detect_charset` exception handler and exception-chain attribute probes.
- `extensions/sqlalchemy/alembic/hooks.py:11,27-35,46-47,56,103-116,145-165`: `ensure_module`, `_vector_type_classes`, `getattr(sa_mod, ...)` loop, and `.dimensions` reads.
- `extensions/sqlalchemy/alembic/ops.py:264`: untyped `operation` parameter.
- `extensions/sqlalchemy/types.py:370-385,444-459,686-714,770-779`: pgvector binding, geography WKT coercion, and `MsgspecJSON.process_result_value`[^sa-types].

## Contracts & Edge Cases

- `dialects/spanner.py:36`: delete dead `_GRPC_UNAVAILABLE_CODE`.
- `dialects/mysql.py:51-52,64,72`: narrow `_detect_charset` `except Exception:` to `except exc.SQLAlchemyError:`; replace `getattr(current, "args", ...)` and `getattr(current, "__cause__", ...)` with direct `current.args` and `current.__cause__`.
- `alembic/hooks.py:11,27-35,46-47,56,103-116,145-165`: import vector and JSON column types directly from `vertebra.extensions.sqlalchemy.types`; delete `ensure_module`, `_vector_type_classes`, and the `getattr(sa_mod, ...)` loop; read `.dimensions` directly on our vector types. Keep `getattr(..., "precision", None)` and the `autogen_context`/`dialect` host probes.
- `alembic/ops.py:264`: type `operation: CreateVectorIndexOp | DropVectorIndexOp | CreateViewOp | DropViewOp`.
- `types.py:370-385,444-459,686-714,770-779`: extract `_bind_pgvector_text` (deleting the dead `isinstance(..., (list, tuple))` branch), extract `_coerce_geography_wkt`, and merge the `memoryview` and `(bytes, bytearray)` branches in `MsgspecJSON.process_result_value`.
- Keep SQLAlchemy and Alembic hook signatures unchanged.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Dialect and type suites | Listed tests | Pass unchanged. |
| Alembic autogenerate hooks | Vector and JSON columns | Same render and comparison output without `ensure_module`. |
| Geography and pgvector binds | Vectors, WKT strings, bytes/memoryview JSON | Identical SQL bind and result values. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py src/py/tests/unit/extensions/test_postgres_compiler_transport.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `_GRPC_UNAVAILABLE_CODE` is absent from `dialects/spanner.py`.
- `alembic/hooks.py` contains no `ensure_module` or `_vector_type_classes`.
- `dialects/mysql.py` catches `exc.SQLAlchemyError` in `_detect_charset` and reads `.args` / `.__cause__` directly.
- `alembic/ops.py` types `operation` as `CreateVectorIndexOp | DropVectorIndexOp | CreateViewOp | DropViewOp`.
- `types.py` defines `_bind_pgvector_text` and `_coerce_geography_wkt` with merged `MsgspecJSON` byte/memoryview decoding.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^sa-types]: `src/py/vertebra/extensions/sqlalchemy/types.py` — SQLAlchemy column types.
