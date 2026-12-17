---
type: Task
id: "ch06:t34"
chapter_id: ch06-sqlspec-adapters
title: "Issues #409, #411, #413, #414: Register 4 engines in SQLSpec adapter contract suite"
description: "Add db2, sybase, databricks, and datafusion AdapterContractCase entries and exception cases to test_adapter_contract.py and verify the complete 12-engine SQLSpec adapter suite."
worksheet_format: compact
status: complete
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch06:t33"
read_set:
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:224-332"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:418-760"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:852-980"
files: []
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
estimated_loc: 240
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: adapter-contract
    resource: "repo:src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::ENGINE_CASES"
    title: "Engine-parametrized SQLSpec adapter contract suite"
tags:
  - sqlspec
  - contract-tests
  - db2
  - sybase
  - databricks
  - datafusion
---

## Objective & Scope Boundary

Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py` to include `"db2"`, `"sybase"`, `"databricks"`, and `"datafusion"` in `ENGINE_CASES`, verifying full 12-engine parity across statement config isolation, lazy exports, ADK store resolution, `reconcile` hooks, migration discovery, and exception translation.

## Bounded Read Manifest

- `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:224-332` — `ReconcileVariantExpectation` defaults (`events_drop_substrings` and `litestar_drop_substrings` default to `("DROP TABLE IF EXISTS",)`), `AdapterContractCase`, and the `optional_package` property.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:418-760` — existing `ENGINE_CASES` entries (the `mssql` entry at `477-517` is the closest model) and `test_adapter_statement_config_isolates_codecs`.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:852-980` — `test_adapter_reconcile_hooks`, which reads every `ReconcileVariantExpectation` field.

## Contracts & Edge Cases

- Add `optional_package_override: str | None = None` to `AdapterContractCase` so `optional_package` returns `self.optional_package_override or f"vertebra._{self.engine}"` (`datafusion` sets `optional_package_override="datafusion"`, avoiding a spurious skip for nonexistent `vertebra._datafusion`).
- Add `_db2_exception_cases()`, `_sybase_exception_cases()`, `_databricks_exception_cases()`, and `_datafusion_exception_cases()`, each returning `tuple[tuple[BaseException, type[Exception] | None], ...]` with at least one mapped native error, one engine-specific code or message from the `map_*_exception` tables in `ch06:t01`, `ch06:t09`, `ch06:t17`, and `ch06:t25`, and one unmapped `ValueError("plain")` expecting `None`.
- Add `ENGINE_CASES` entries. Each sets `wrong_adapter_engine="sqlite"`, the six `ADKStoreContract` names built from its prefix, and one `ReconcileVariantExpectation`:
  - `"db2"`: `prefix="DB2"`, `adapter_name="vertebra_db2"`, `dialect="db2"`, config kwargs `{"url": "db2://db2inst1:pw@127.0.0.1:50000/appdb"}`. Variant: `extension_config={"litestar": {"session_table": "app.vtb_sessions"}, "events": {"queue_table": "app.vtb_events"}}`, `expected_events_schema="APP"`, `expected_events_table="VTB_EVENTS"`, `expected_litestar_schema="APP"`, `expected_litestar_table="VTB_SESSIONS"`, `events_drop_substrings=("BEGIN", "DROP TABLE")`, `litestar_drop_substrings=("BEGIN", "DROP TABLE")`, `litestar_companion_name="IX_VTB_SESSIONS_EXP"`, `litestar_companion_ddl_substrings=("CREATE INDEX IX_VTB_SESSIONS_EXP",)`. These match the handler-guarded `BEGIN ... DROP TABLE ... END` drops and upper-cased names from `ch06:t05`; the default `"DROP TABLE IF EXISTS"` would fail.
  - `"sybase"`: `prefix="Sybase"`, `adapter_name="vertebra_sybase"`, `dialect="sybase"`, config kwargs `{"url": "sybase://sa:pw@127.0.0.1:5000/appdb"}`. Variant: the same `extension_config`, `expected_events_schema="app"`, `expected_events_table="vtb_events"`, `expected_litestar_schema="app"`, `expected_litestar_table="vtb_sessions"`, `events_drop_substrings=("IF OBJECT_ID", "DROP TABLE")`, `litestar_drop_substrings=("IF OBJECT_ID", "DROP TABLE")`, `events_companion_statement_substrings=("dbo.sysindexes",)`, `litestar_companion_name="IX_vtb_sessions_expires_at"`, `litestar_companion_ddl_substrings=("dbo.sysindexes", "CREATE INDEX IX_vtb_sessions_expires_at")`, `litestar_companion_ddl_forbidden=("WHERE expires_at IS NOT NULL",)`. These match the `IF OBJECT_ID(...) IS NOT NULL DROP TABLE` drops from `ch06:t13`.
  - `"databricks"`: `prefix="Databricks"`, `adapter_name="vertebra_databricks"`, `dialect="databricks"`, config kwargs `{"host": "adb-1.azuredatabricks.net", "http_path": "/sql/1.0/warehouses/abc123", "token": "dapi-test"}`. Variant: `expected_drop_count=1`, `events_companion_statement_substrings=None`, `events_companion_index_count=0`, `litestar_companion_index_count=0`, and the default `"DROP TABLE IF EXISTS"` drop substrings.
  - `"datafusion"`: `prefix="DataFusion"`, `adapter_name="vertebra_datafusion"`, `dialect="datafusion"`, `optional_package_override="datafusion"`, config kwargs `{}`. Variant: the same five settings as `"databricks"`.
- Extend the `test_adapter_statement_config_isolates_codecs` parameter list with `("db2", "db2", ParameterStyle.QMARK)`, `("sybase", "sybase", ParameterStyle.QMARK)`, `("databricks", "databricks", ParameterStyle.QMARK)`, and `("datafusion", "postgres", ParameterStyle.NUMERIC)`. DataFusion statements parse as `"postgres"` while the config and driver report `dialect == "datafusion"`.

## Test Matrix

- `test_adapter_statement_config_isolates_codecs`, `test_adapter_registration_and_lazy_exports`, `test_adapter_adk_store_resolution`, `test_adapter_reconcile_hooks`, `test_adapter_migrations_discovery`, and `test_adapter_exception_mapping` pass for all 12 engines (`sqlite`, `mysql`, `mssql`, `duckdb`, `postgres`, `oracle`, `bigquery`, `spanner`, `db2`, `sybase`, `databricks`, `datafusion`).

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py && uv run --no-sync ruff format --check src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py && uv run --no-sync mypy src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/ src/py/tests/unit/extensions/test_import_boundaries.py src/py/tests/unit/test_import_boundaries.py -q --tb=short
```

## Acceptance Criteria

- [x] All 12 engines pass `test_adapter_contract.py` with zero skipped cases for `db2`, `sybase`, `databricks`, or `datafusion`.
- [x] Complete `src/py/tests/unit/extensions/sqlspec/adapters/`, `extensions/test_import_boundaries.py`, and `test_import_boundaries.py` suites pass cleanly alongside `ruff` and `mypy` (wheel exclusions and `test_extension_wheels.py` / `make core-wheel-check` / `make server-wheel-check` run next in `ch06:t35`).
