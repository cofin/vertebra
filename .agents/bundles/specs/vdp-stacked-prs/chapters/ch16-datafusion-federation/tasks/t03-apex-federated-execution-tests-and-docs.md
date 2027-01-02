---
type: Task
id: "ch16:t03"
chapter_id: ch16-datafusion-federation
title: "Implement executable ApexFederatedQuery, update federation tests, and sync OKF and lakehouse docs"
description: "Implement execute_arrow, stream_arrow_ipc, bound session parameters, and real explain plans on ApexFederatedQuery in extensions/ords/apex/bridge.py, update unit tests, and sync OKF query-pipeline-cdc-and-tenancy.md and docs/usage/lakehouse.md."
status: stable
state: pending
priority: P2
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on:
  - "ch15:t01"
  - "ch16:t01"
  - "ch16:t02"
read_set:
  - python/vertebra/extensions/apex/bridge.py
  - python/vertebra/db/adapters/datafusion/driver.py
  - tests/unit/db/adapters/datafusion/test_datafusion.py
  - .agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
files:
  - python/vertebra/extensions/ords/apex/bridge.py
  - .agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
  - docs/usage/lakehouse.md
tests:
  - tests/unit/db/adapters/datafusion/test_datafusion.py
  - tests/unit/extensions/ords/test_ords_federated.py
estimated_loc: 460
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: apex-federated
    resource: repo:python/vertebra/extensions/apex/bridge.py::ApexFederatedQuery
    title: "Baseline ApexFederatedQuery relocated to extensions/ords/apex/bridge.py in ch15"
  - id: df-driver
    resource: repo:python/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine
    title: "DataFusionEngine execution and explain_plan surface"
  - id: df-tests
    resource: repo:tests/unit/db/adapters/datafusion/test_datafusion.py
    title: "Existing DataFusion unit test suite updated for relational/lakehouse formats"
  - id: okf-datafusion
    resource: repo:.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
    title: "OKF knowledge chapter covering DataFusionEngine"
tags:
  - datafusion
  - ords
  - apex
  - federation
  - docs
  - okf
---

# `ch16:t03` — Executable `ApexFederatedQuery`, Federation Tests & Docs/OKF Sync

## Objective & Scope Boundary

Upgrade `ApexFederatedSource` and `ApexFederatedQuery` in `python/vertebra/extensions/ords/apex/bridge.py` (created by `ch15:t01`) from a logical-only stub to real DataFusion federated execution (`execute_arrow()`, `stream_arrow_ipc()`, async counterparts, bound session parameters, and real non-empty logical/physical explain plans) (`#731`). Update `tests/unit/db/adapters/datafusion/test_datafusion.py`, add `tests/unit/extensions/ords/test_ords_federated.py`, and synchronize `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` [^okf-datafusion] and `docs/usage/lakehouse.md`.

## Bounded Read Manifest

- `python/vertebra/extensions/apex/bridge.py` (baseline reference) and `python/vertebra/extensions/ords/apex/bridge.py` (created by `ch15:t01`) — `ApexFederatedSource` and `ApexFederatedQuery` [^apex-federated].
- `python/vertebra/db/adapters/datafusion/{config.py,core.py,driver.py,providers.py}` (updated by `ch16:t01` and `ch16:t02`) — `DataFusionEngine` parameterized SQL, `ListingTable`, lakehouse, and relational pushdown APIs [^df-driver].
- `tests/unit/db/adapters/datafusion/test_datafusion.py` — Update `test_datafusion_register_table_rejects_unsupported_formats` so `"vortex"` remains `NotSupportedError` while newly supported relational formats validate URI/driver preconditions cleanly [^df-tests].
- `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` and `docs/usage/lakehouse.md` (created by `ch13`) — Present-tense OKF and user-doc targets.

## Contracts & Edge Cases

- **`ApexFederatedSource` (`extensions/ords/apex/bridge.py`)**:
  - Expand `format` to `Literal["parquet", "arrow", "csv", "ndjson", "postgres", "oracle", "duckdb", "bigquery", "snowflake", "spanner", "iceberg", "ducklake"] = "parquet"`.
  - Add optional `source_table: str | None = None`, `snapshot_id: int | None = None`, `storage_options: dict[str, Any] = msgspec.field(default_factory=dict)`, and `driver: Any = None` (or accept `driver` on `register_source(source, *, driver=None, schema=None)`).
- **`ApexFederatedQuery` (`extensions/ords/apex/bridge.py`)**:
  - Remove the logical-only `_logical_sources` bypass: `register_source(...)` delegates directly to `self._engine.register_relational_table(...)`, `register_lake_table(...)`, or `register_table(...)` so every registered source participates in real DataFusion planning and execution.
  - `_compile_apex_binds(context: ApexSessionContext, sql: str) -> tuple[str, dict[str, Any]]`:
    - Builds the session bind mapping: `{"APP_ID": context.app_id, "APP_PAGE_ID": context.page_id, "APP_SESSION": context.session_id, "APP_USER": context.app_user, **context.page_items}`.
    - Lexes SQL skipping `'...'` string literals (including `''` escapes), `"..."` quoted identifiers, `-- ...\n` line comments, and `/* ... */` block comments; rewrites `:BIND_NAME` placeholders into DataFusion `$BIND_NAME` named parameters and collects only referenced binds in `used_binds`.
    - Raises `KeyError` / `ValueError` fail-closed when SQL references an unbound `:UNKNOWN_ITEM`.
  - `build_federated_plan(self, context: ApexSessionContext, sql: str) -> dict[str, Any]` calls `self._engine.explain_plan(compiled_sql, param_values=used_binds)` and returns non-empty `logical_plan`, `physical_plan`, `plan`, `referenced_tables`, `apex_session`, and `session_binds`.
  - `execute_arrow(self, context: ApexSessionContext, sql: str) -> Any` and `stream_arrow_ipc(self, context: ApexSessionContext, sql: str) -> bytes` (plus `async def aexecute_arrow` and `async def astream_arrow_ipc`) execute federated SQL via `self._engine` with `param_values=used_binds` and zero string interpolation.
- **Docs & OKF Sync**:
  - Update `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` truth block, body, and `sources` footnotes for DataFusion native object-store `ListingTable`, `vertebra.db.lake` registration, relational pushdown `TableProvider`s, and executable `ApexFederatedQuery`.
  - Update `docs/usage/lakehouse.md` with cold-reader examples of partitioned object-store scans, Iceberg/DuckLake + relational federated joins, and `ApexFederatedQuery`.

## Test Matrix

| Suite | Focus |
| --- | --- |
| `tests/unit/extensions/ords/test_ords_federated.py` | Federated join between a relational pushdown source and partitioned Parquet dataset via `ApexFederatedQuery.execute_arrow()` and `stream_arrow_ipc()`, verifying `:APP_ID`, `:APP_PAGE_ID`, `:APP_SESSION`, `:APP_USER`, and bound `:P12_*` page items, literal `':APP_USER'` preservation inside strings/comments, unbound `:MISSING` failure, and non-empty `logical_plan`/`physical_plan`. |
| `tests/unit/db/adapters/datafusion/test_datafusion.py` | Updated format-rejection checks keeping `"vortex"` rejected while verifying relational/lakehouse registration preconditions. |

## Verification

```bash
uv run --no-sync ruff check python/vertebra/db/adapters/datafusion python/vertebra/extensions/ords/apex/bridge.py tests/unit/db/adapters/datafusion tests/unit/extensions/ords/test_ords_federated.py && uv run --no-sync pytest tests/unit/db/adapters/datafusion tests/unit/extensions/ords/test_ords_federated.py -q --tb=short && flow okf validate --strict --json
```

## Acceptance Criteria

1. `ApexFederatedQuery.build_federated_plan()` returns non-empty `logical_plan` and `physical_plan` for federated relational + Parquet/lakehouse queries (zero `_logical_sources` blank-plan bypass).
2. `ApexFederatedQuery.execute_arrow()` and `stream_arrow_ipc()` bind `:APP_ID`, `:APP_PAGE_ID`, `:APP_SESSION`, `:APP_USER`, and page items safely via DataFusion `param_values` without altering `:TOKEN` inside SQL string literals or comments.
3. All unit and integration tests under `tests/unit/db/adapters/datafusion/` and `tests/unit/extensions/ords/test_ords_federated.py` pass.
4. `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` and `docs/usage/lakehouse.md` are updated in present tense and `flow okf validate --strict --json` reports zero errors.

[^apex-federated]: `python/vertebra/extensions/apex/bridge.py::ApexFederatedQuery`
[^df-driver]: `python/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine`
[^df-tests]: `tests/unit/db/adapters/datafusion/test_datafusion.py`
[^okf-datafusion]: `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md`
