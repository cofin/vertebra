---
type: Task
id: "ch06:t17"
chapter_id: ch06-sqlspec-adapters
title: "Issue #413 (part 1): Implement Databricks SQLSpec core helpers and exception mapping"
description: "Create src/py/vertebra/extensions/sqlspec/adapters/databricks/core.py with DriverParameterProfile, StatementConfig builders, DatabricksConfig normalization, 3-part Unity Catalog identifier helpers, and map_databricks_exception."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/databricks/config.py:25-110"
  - "src/py/vertebra/db/adapters/databricks/config.py:130-187"
  - "src/py/vertebra/db/adapters/databricks/core.py:30-75"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:1-288"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:322-372"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py:339-360"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:161-183"
  - "src/py/vertebra/extensions/sqlspec/statement.py:57-94"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/core.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: dbx-config
    resource: "repo:src/py/vertebra/db/adapters/databricks/config.py::DatabricksConfig"
    title: "Databricks native configuration and auth options"
  - id: dbx-core
    resource: "repo:src/py/vertebra/db/adapters/databricks/core.py::DatabricksCore"
    title: "Databricks native bridge and token provider"
  - id: mssql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py::driver_profile"
    title: "Reference isolated adapter core module"
tags:
  - sqlspec
  - databricks
  - core
  - exceptions
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/databricks/core.py` and seed `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py` for GitHub issue `#413`. Keep `core.py` free of `vertebra.extensions.sqlspec.driver` and sibling adapter imports.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/databricks/config.py:25-110` — `DatabricksConfig` fields, auth options, and `requires_statement_autocommit`.
- `src/py/vertebra/db/adapters/databricks/config.py:130-187` — `DatabricksConfig.from_url`.
- `src/py/vertebra/db/adapters/databricks/core.py:30-75` — `DatabricksCore.load_native_module` and `build_token_provider`.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:1-288` — imports, profile, statement config, row helpers, and `map_mssql_exception()`.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:322-372` — `build_connection_config()` keyword contract and unknown-key rejection.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py:339-360` — `resolve_storage_backend()` resolution order.
- `src/py/vertebra/extensions/sqlspec/driver/config.py:161-183` — `_resolve_engine_config` calls `build_fn(connection_config=..., driver_features=..., broker=..., overrides=...)`.
- `src/py/vertebra/extensions/sqlspec/statement.py:57-94` — `build_cached_statement_config()`.

## Symbol & Signature Contracts

- **`driver_profile() -> DriverParameterProfile`**:
  - `name="vertebra_databricks"`, `default_style=ParameterStyle.QMARK`, `supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_PYFORMAT}`, `default_execution_style=ParameterStyle.QMARK`, `supported_execution_styles={ParameterStyle.QMARK}`, `has_native_list_expansion=False`, `preserve_parameter_format=False`, `needs_static_script_compilation=False`, `allow_mixed_parameter_styles=False`, `preserve_original_params_for_many=False`, `json_serializer_strategy="helper"`, `custom_type_coercions=build_uuid_coercions(native=False)`, `default_dialect="databricks"`, `extras={"json_serializer": encode_json, "json_deserializer": decode_json}`.
- **`build_statement_config(*, json_serializer: Callable[[Any], str] | None = None, json_deserializer: Callable[[str], Any] | None = None) -> StatementConfig`** and **`default_statement_config() -> StatementConfig`**:
  - Delegate to `build_cached_statement_config("databricks", driver_profile, json_serializer=json_serializer, json_deserializer=json_deserializer)`.
- **`build_connection_config(connection_config: Mapping[str, Any] | None = None, driver_features: Mapping[str, Any] | None = None, broker: Any = None, overrides: Mapping[str, Any] | None = None) -> DatabricksConfig`**:
  - This is the `build_fn` that `_AdapterLifecycleMixin._resolve_engine_config` calls with those four keywords.
  - Merge `connection_config`, then `overrides`. Flatten a mapping under `extra` with `setdefault`, and raise `ImproperConfigurationError` when `extra` is not a mapping.
  - Normalize aliases: `server_hostname` -> `host`, `access_token` -> `token`, `credentials_provider` -> `token_provider`.
  - Pop `url` and `dsn` (`url` wins), drop `share_pool`, `min_size`, `max_size`, and `driver`, and ignore `driver_features`.
  - Raise `ImproperConfigurationError("Unsupported Databricks pool/connection parameter(s): ...")` for keys outside `DatabricksConfig.__struct_fields__`.
  - Set `broker` when it is not `None` and the merged keys do not already hold one.
  - Return `DatabricksConfig.from_url(url, **kwargs)` when a non-empty `databricks://` URL is present, else `DatabricksConfig(**kwargs)`.
- **Unity Catalog identifier & value helpers**:
  - `quote_databricks_identifier(identifier: str) -> str` (backtick-quoting per segment), `split_databricks_table_name(identifier: str) -> tuple[str | None, str | None, str]` (3-part `catalog.schema.table` splitting), `qualify_databricks_table(config: Any, table_name: str) -> str`, `databricks_ensure_utc(value: datetime | str) -> datetime`, `databricks_json_dict(raw: Any, deserializer: Callable[[str], Any]) -> dict[str, Any]`, `databricks_row_value(row: Any, column: str, index: int) -> Any`, `is_databricks_table_missing(exc: BaseException) -> bool` (checks `table_or_view_not_found`, `cannot be found`, `does not exist`), `resolve_storage_backend(storage_backend: ObjectStoreBackend | str | None = None, driver_features: Mapping[str, Any] | None = None, *, artifact_storage_uri: str | None = None) -> ObjectStoreBackend | None`, an adapter-local copy of the BigQuery resolver logic: explicit argument, then `driver_features["storage_backend"]`, then `artifact_storage_uri`; `str` values build `ObjectStoreBackend(value)`; unsupported values raise `ImproperConfigurationError`. Import `ObjectStoreBackend` from `vertebra.extensions.sqlspec.storage`.
- **`map_databricks_exception(exc: BaseException) -> Exception | None`**:
  - Return `None` if `isinstance(exc, SQLSpecError)`.
  - Map `NotSupportedError` -> `DialectNotSupportedError`, `QueryCancelledError` -> `OperationCancelledError`, `SerializationFailure` -> `SerializationConflictError`, `ConnectionFailure` -> `DatabaseConnectionError`.
  - Inspect HTTP `status_code` (`401`/`403` -> `PermissionDeniedError`, `404` -> `NotFoundError`, `408`/`504` -> `QueryTimeoutError`, `409` -> `IntegrityError`, `429` -> `OperationalError`, `400` -> `SQLParsingError` / `DataError`) and Databricks SQL error classes (`PARSE_SYNTAX_ERROR` / `SYNTAX_ERROR` -> `SQLParsingError`, `TABLE_OR_VIEW_NOT_FOUND` / `SCHEMA_NOT_FOUND` -> `NotFoundError`, `UNAUTHORIZED` / `PERMISSION_DENIED` -> `PermissionDeniedError`, `CONCURRENT_APPEND` / `DELTA_CONCURRENT_` -> `SerializationConflictError`, `CHECK_CONSTRAINT_VIOLATION` -> `CheckViolationError`, `NOT_NULL_CONSTRAINT_VIOLATION` -> `NotNullViolationError`, `INVALID_SESSION` / `SESSION_EXPIRED` -> `DatabaseConnectionError`, `TIMEOUT` / `TIMED_OUT` -> `QueryTimeoutError`).

## Edge Cases & Error Semantics

- Reject empty or `> 3`-segment table identifiers in `split_databricks_table_name` with `ImproperConfigurationError`.
- Preserve codec isolation across `build_statement_config` and `default_statement_config`.

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py` verifying:
  - `driver_profile()`, `default_statement_config()`, and codec isolation.
  - `build_connection_config(connection_config=..., overrides=..., broker=...)` with `databricks://` URLs, `server_hostname`/`access_token` aliases, unknown-key rejection, and Unity Catalog defaults.
  - 3-part `split_databricks_table_name()`, `qualify_databricks_table()`, `is_databricks_table_missing()`, and parametrized `map_databricks_exception()` cases.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/databricks/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/databricks/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/databricks/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py -q --tb=short
```

## Acceptance Criteria

- [x] `adapters/databricks/core.py` compiles isolated `StatementConfig` instances, normalizes `DatabricksConfig`, handles 3-part Unity Catalog names, and maps Databricks REST/Thrift errors.
- [x] `ruff`, `mypy`, and `test_databricks.py` pass with zero errors.

## Notes & Discoveries

None yet.
