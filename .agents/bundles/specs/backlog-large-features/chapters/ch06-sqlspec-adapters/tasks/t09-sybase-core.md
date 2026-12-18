---
type: Task
id: "ch06:t09"
chapter_id: ch06-sqlspec-adapters
title: "Issue #411 (part 1): Implement Sybase SQLSpec core helpers and exception mapping"
description: "Create src/py/vertebra/extensions/sqlspec/adapters/sybase/core.py with DriverParameterProfile, StatementConfig builders, SybaseConfig normalization, rewrite_sybase_placeholders, identifier helpers, and map_sybase_exception, plus unit tests in test_sybase.py."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/sybase/config.py:21-73"
  - "src/py/vertebra/db/adapters/sybase/config.py:140-208"
  - "src/py/vertebra/db/adapters/sybase/core.py:20-101"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:1-288"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:322-372"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:161-183"
  - "src/py/vertebra/extensions/sqlspec/statement.py:57-94"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/core.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
estimated_loc: 240
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: sybase-config
    resource: "repo:src/py/vertebra/db/adapters/sybase/config.py::SybaseConfig"
    title: "Sybase ASE native configuration and URL parser"
  - id: sybase-core
    resource: "repo:src/py/vertebra/db/adapters/sybase/core.py::SybaseCore"
    title: "Sybase native placeholder rewriter and client factories"
  - id: mssql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py::driver_profile"
    title: "Reference isolated adapter core module"
tags:
  - sqlspec
  - sybase
  - core
  - exceptions
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/sybase/core.py` and seed `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py` for GitHub issue `#411`. Keep `core.py` free of `vertebra.extensions.sqlspec.driver` and sibling adapter imports.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/sybase/config.py:21-73` — `SybaseConfig` fields and TLS/password encryption defaults.
- `src/py/vertebra/db/adapters/sybase/config.py:140-208` — `SybaseConfig.from_url` and `from_dsn`.
- `src/py/vertebra/db/adapters/sybase/core.py:20-101` — `SybaseCore.rewrite_placeholders` and module-level `rewrite_sybase_placeholders`.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:1-288` — imports, profile, statement config, bracket identifiers, row helpers, and `map_mssql_exception()`.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:322-372` — `build_connection_config()` keyword contract and unknown-key rejection.
- `src/py/vertebra/extensions/sqlspec/driver/config.py:161-183` — `_resolve_engine_config` calls `build_fn(connection_config=..., driver_features=..., broker=..., overrides=...)`.
- `src/py/vertebra/extensions/sqlspec/statement.py:57-94` — `build_cached_statement_config()`.

## Symbol & Signature Contracts

- **`driver_profile() -> DriverParameterProfile`**:
  - `name="vertebra_sybase"`, `default_style=ParameterStyle.QMARK`, `supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_PYFORMAT, ParameterStyle.POSITIONAL_PYFORMAT}`, `default_execution_style=ParameterStyle.QMARK`, `supported_execution_styles={ParameterStyle.QMARK}`, `has_native_list_expansion=False`, `preserve_parameter_format=False`, `needs_static_script_compilation=False`, `allow_mixed_parameter_styles=False`, `preserve_original_params_for_many=False`, `json_serializer_strategy="helper"`, `custom_type_coercions=build_uuid_coercions(native=False)`, `default_dialect="sybase"`, `extras={"json_serializer": encode_json, "json_deserializer": decode_json}`.
- **`build_statement_config(*, json_serializer: Callable[[Any], str] | None = None, json_deserializer: Callable[[str], Any] | None = None) -> StatementConfig`** and **`default_statement_config() -> StatementConfig`**:
  - Delegate to `build_cached_statement_config("sybase", driver_profile, json_serializer=json_serializer, json_deserializer=json_deserializer)`.
- **`rewrite_sybase_placeholders(sql: str) -> tuple[str, int]`**: delegate to `SybaseCore.rewrite_placeholders(sql)`.
- **`build_connection_config(connection_config: Mapping[str, Any] | None = None, driver_features: Mapping[str, Any] | None = None, broker: Any = None, overrides: Mapping[str, Any] | None = None) -> SybaseConfig`**:
  - This is the `build_fn` that `_AdapterLifecycleMixin._resolve_engine_config` calls with those four keywords.
  - Merge `connection_config`, then `overrides`. Flatten a mapping under `extra` with `setdefault`, and raise `ImproperConfigurationError` when `extra` is not a mapping.
  - Normalize aliases: `server` / `address` -> `host`, `uid` -> `user`, `pwd` -> `password`, `db` -> `database`, `timeout` / `connect_timeout` (seconds) -> `connect_timeout_ms`, `statement_cache_size` -> `statement_cache_capacity`.
  - Pop `url`, `dsn`, `conninfo`, and `connection_string` in that order of precedence, drop `share_pool` and `driver`, and ignore `driver_features`.
  - Raise `ImproperConfigurationError("Unsupported Sybase pool/connection parameter(s): ...")` for keys outside `SybaseConfig.__struct_fields__`.
  - Set `broker` when it is not `None` and the merged keys do not already hold one.
  - Return `SybaseConfig.from_url(url, **kwargs)` when a non-empty URL is present, else `SybaseConfig(**kwargs)`.
- **Identifier & value helpers**:
  - `quote_bracket_identifier(identifier: str) -> str`, `split_schema_and_table(identifier: str, *, default_schema: str = "dbo") -> tuple[str, str]`, `sybase_table_ref(table_name: str, *, default_schema: str = "dbo") -> str`, `escape_sql_literal(value: str) -> str`, `sybase_ensure_utc(value: datetime | str) -> datetime`, `sybase_json_dict(raw: Any, deserializer: Callable[[str], Any]) -> dict[str, Any]`, `sybase_row_value(row: Any, column: str, index: int) -> Any`, `is_sybase_table_missing(exc: BaseException) -> bool`.
- **`map_sybase_exception(exc: BaseException) -> Exception | None`**:
  - Return `None` if `isinstance(exc, SQLSpecError)`.
  - Map `NotSupportedError` -> `DialectNotSupportedError`, `QueryCancelledError` -> `OperationCancelledError`, `SerializationFailure` -> `SerializationConflictError`, `ConnectionFailure` -> `DatabaseConnectionError`, `NotFoundError` (`vertebra._vertebra`) -> `NotFoundError` (`sqlspec.exceptions`).
  - Extract ASE error numbers (`errno` attribute or `(N,` / `Msg N` pattern):
    - `2601`, `2627` -> `UniqueViolationError`
    - `546` -> `ForeignKeyViolationError`; `547` -> `CheckViolationError` if `"CHECK"` in message else `ForeignKeyViolationError`; `548` -> `CheckViolationError`
    - `233`, `515` -> `NotNullViolationError`
    - `1205` -> `DeadlockError`
    - `1222`, `12205`, `-2` -> `QueryTimeoutError`
    - `3906` -> `TransactionError`
    - `207`, `208` -> `NotFoundError`
    - `102`, `105`, `156`, `11021` -> `SQLParsingError`
    - `4002`, `18456` -> `PermissionDeniedError`
    - `4060`, `20002`, `20009` -> `DatabaseConnectionError`
    - `1105`, `2762` -> `OperationalError`

## Edge Cases & Error Semantics

- Reject empty table names in `split_schema_and_table` with `ImproperConfigurationError`.
- Preserve codec isolation across repeated `build_statement_config` and `default_statement_config` calls.

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py` verifying:
  - `driver_profile()`, `default_statement_config()`, codec isolation, and `rewrite_sybase_placeholders()`.
  - `build_connection_config(connection_config=..., overrides=..., broker=...)` with `sybase://` and `sybases://` URLs, `server`/`uid`/`pwd` aliases, unknown-key rejection, and TLS invariants.
  - `split_schema_and_table()`, `quote_bracket_identifier()`, `is_sybase_table_missing()`, and parametrized `map_sybase_exception()` coverage.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sybase/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/sybase/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sybase/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py -q --tb=short
```

## Acceptance Criteria

- [x] `adapters/sybase/core.py` compiles isolated `StatementConfig` instances, normalizes `SybaseConfig`, rewrites placeholders, and maps Sybase ASE errors.
- [x] `ruff`, `mypy`, and `test_sybase.py` pass with zero errors.

## Notes & Discoveries

None yet.
