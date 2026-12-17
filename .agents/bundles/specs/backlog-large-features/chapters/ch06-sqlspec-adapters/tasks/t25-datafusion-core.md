---
type: Task
id: "ch06:t25"
chapter_id: ch06-sqlspec-adapters
title: "Issue #414 (part 1): Implement DataFusion SQLSpec core helpers and exception mapping"
description: "Create src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py with DriverParameterProfile (NUMERIC/$1 over postgres SQLGlot parsing), DataFusionConfig normalization, table registration coercion, and map_datafusion_exception."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/datafusion/config.py:15-129"
  - "src/py/vertebra/db/adapters/datafusion/core.py:26-120"
  - "src/py/vertebra/db/adapters/datafusion/driver.py:20-60"
  - "src/py/vertebra/db/adapters/datafusion/driver.py:143-154"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py:1-120"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py:188-247"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:161-183"
  - "src/py/vertebra/extensions/sqlspec/statement.py:57-94"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py
estimated_loc: 260
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: df-config
    resource: "repo:src/py/vertebra/db/adapters/datafusion/config.py::DataFusionConfig"
    title: "DataFusion native configuration and TableRegistration"
  - id: df-core
    resource: "repo:src/py/vertebra/db/adapters/datafusion/core.py::DataFusionCore"
    title: "DataFusion SessionContext and source registration helpers"
  - id: duckdb-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py::build_profile"
    title: "Reference analytical SQLSpec core module"
tags:
  - sqlspec
  - datafusion
  - core
  - exceptions
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py` and seed `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py` for GitHub issue `#414`. Keep `core.py` free of `vertebra.extensions.sqlspec.driver` and sibling adapter imports.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/datafusion/config.py:15-129` — `DataFusionMode`, `TableRegistration`, `DataFusionConfig`, and `from_url`. `DataFusionConfig` has no `broker` field.
- `src/py/vertebra/db/adapters/datafusion/core.py:26-120` — `DataFusionCore.build_session_context` (information schema stays off) and source registration helpers.
- `src/py/vertebra/db/adapters/datafusion/driver.py:20-60` and `143-154` — `DataFusionEngine.__init__(config, *, ctx=None)` and `_ensure_context()`.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py:1-120` — analytical imports, `_identity`, `build_profile()`, and `build_statement_config()`.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py:188-247` — keyword-only `build_connection_config()` contract.
- `src/py/vertebra/extensions/sqlspec/driver/config.py:161-183` — `_resolve_engine_config` calls `build_fn(connection_config=..., driver_features=..., broker=..., overrides=...)`.
- `src/py/vertebra/extensions/sqlspec/statement.py:57-94` — `build_cached_statement_config()`.

## Symbol & Signature Contracts

- **`driver_profile() -> DriverParameterProfile`** (a function, as in the MSSQL adapter; the DuckDB reference names its factory `build_profile`):
  - `name="vertebra_datafusion"`, `default_style=ParameterStyle.NUMERIC`, `supported_styles={ParameterStyle.NUMERIC, ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_DOLLAR, ParameterStyle.NAMED_PYFORMAT}`, `default_execution_style=ParameterStyle.NUMERIC`, `supported_execution_styles={ParameterStyle.NUMERIC}`, `has_native_list_expansion=False`, `preserve_parameter_format=False`, `needs_static_script_compilation=False`, `allow_mixed_parameter_styles=False`, `preserve_original_params_for_many=False`, `json_serializer_strategy="helper"`, `custom_type_coercions={bool: _identity, datetime: time_iso_convert, date: time_iso_convert, Decimal: build_decimal_converter(mode="string"), **build_uuid_coercions()}`, `default_dialect="postgres"` (because SQLGlot lacks `"datafusion"` and DataFusion parses PostgreSQL-compatible SQL syntax), `extras={"json_serializer": encode_json, "json_deserializer": decode_json}`.
- **`build_statement_config(*, json_serializer: Callable[[Any], str] | None = None, json_deserializer: Callable[[str], Any] | None = None) -> StatementConfig`** and **`default_statement_config() -> StatementConfig`**:
  - Delegate to `build_cached_statement_config("postgres", driver_profile, json_serializer=json_serializer, json_deserializer=json_deserializer)`.
- **`build_connection_config(*, connection_config: Mapping[str, Any] | None = None, driver_features: Mapping[str, Any] | None = None, broker: Any = None, overrides: Mapping[str, Any] | None = None) -> DataFusionConfig`**:
  - This is the `build_fn` that `_AdapterLifecycleMixin._resolve_engine_config` calls with those four keywords.
  - Merge `connection_config`, then `overrides` (skipping `None` values). Flatten a mapping under `extra` with `setdefault`.
  - Pop `url` and `dsn` (`url` wins), drop `share_pool`, `min_size`, `max_size`, and `driver`, and ignore `driver_features` and `broker` (`DataFusionConfig` has no `broker` field).
  - Raise `ImproperConfigurationError("Unsupported DataFusion pool/connection parameter(s): ...")` for keys outside `DataFusionConfig.__struct_fields__`. `tables`, `arrow_tables`, and `object_stores` never reach this function; `ch06:t28` removes them first.
  - Return `DataFusionConfig.from_url(url, **kwargs)` when a non-empty `datafusion://` URL is present, else `DataFusionConfig(**kwargs)`.
- **`enable_information_schema(engine: DataFusionEngine) -> None`**:
  - Runs `engine._ensure_context().sql("SET datafusion.catalog.information_schema = true").collect()`. `DataFusionCore.build_session_context` leaves the information schema off, and `information_schema.tables` then fails with `table 'datafusion.information_schema.tables' not found`. The data dictionary in `ch06:t26` and the config in `ch06:t28` depend on this call.
- **`coerce_table_registrations(tables: Sequence[TableRegistration | Mapping[str, Any]] | Mapping[str, str | TableRegistration | Mapping[str, Any]] | None) -> tuple[TableRegistration, ...]`**:
  - Normalize `TableRegistration` instances, `(name -> uri)` or `(name -> mapping)` entries into validated `TableRegistration` structs.
- **Identifier & value helpers**:
  - `quote_datafusion_identifier(identifier: str) -> str`, `split_schema_and_table(identifier: str, *, default_schema: str = "public") -> tuple[str, str]`, `escape_sql_literal(value: str) -> str`, `datafusion_ensure_utc(value: datetime | str) -> datetime`, `datafusion_json_dict(raw: Any, deserializer: Callable[[str], Any]) -> dict[str, Any]`, `datafusion_row_value(row: Any, column: str, index: int) -> Any`, `is_datafusion_table_missing(exc: BaseException) -> bool`.
- **`map_datafusion_exception(exc: BaseException) -> Exception | None`**:
  - Return `None` if `isinstance(exc, SQLSpecError)`.
  - Map `NotSupportedError` -> `DialectNotSupportedError`, `QueryCancelledError` -> `OperationCancelledError`, `SerializationFailure` -> `SerializationConflictError`, `ConnectionFailure` -> `DatabaseConnectionError`.
  - Map DataFusion error messages (lower-cased, checked in this order): `"table"` + (`"not found"` / `"does not exist"` / `"doesn't exist"`) or `"schema"` + `"does not exist"` -> `NotFoundError` (the engine reports `Error during planning: table 'datafusion.public.<name>' not found`); `"sql parser error"` / `"parser error"` / `"invalid sql"` / `"no field named"` / `"schema error"` -> `SQLParsingError`; `"arrow error"` / `"cannot cast"` / `"type error"` -> `DataError`; `"already exists"` -> `UniqueViolationError`; `"not implemented"` / `"unsupported"` -> `DialectNotSupportedError`; `"cancelled"` -> `OperationCancelledError`.

## Edge Cases & Error Semantics

- Reject `mode="pgwire_fdw"` or `host:port` endpoints via `DataFusionConfig`.
- Keep `default_dialect="postgres"` inside `StatementConfig` so `SQL(...).returns_rows()` and `?` -> `$1` rewriting work cleanly without SQLGlot `"Unknown dialect 'datafusion'"`.

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py` verifying:
  - `driver_profile()`, `default_statement_config()` (`ParameterStyle.NUMERIC`, `?` -> `$1` rewrite, `returns_rows()`), and codec isolation.
  - `build_connection_config(connection_config=..., overrides=...)` (URL, field overrides, unknown-key rejection, ignored `broker`) and `coerce_table_registrations()` for Parquet/CSV/NDJSON/Arrow/remote URIs.
  - `enable_information_schema()` making `information_schema.tables` queryable on a fresh `DataFusionEngine`.
  - `is_datafusion_table_missing()` and parametrized `map_datafusion_exception()` cases.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py -q --tb=short
```

## Acceptance Criteria

- [x] `adapters/datafusion/core.py` compiles isolated `$1` `StatementConfig` instances, normalizes `DataFusionConfig` and `TableRegistration`, and maps DataFusion errors.
- [x] `ruff`, `mypy`, and `test_datafusion.py` pass with zero errors.

## Notes & Discoveries

Implemented `adapters/datafusion/core.py` with `driver_profile()`, `build_statement_config()`, `default_statement_config()`, `build_connection_config()`, `enable_information_schema()`, `coerce_table_registrations()`, identifier/value helpers, and `map_datafusion_exception()`. Verified with `ruff`, `mypy`, `pyright`, and `pytest`.
