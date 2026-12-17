---
type: Task
id: "ch06:t01"
chapter_id: ch06-sqlspec-adapters
title: "Issue #409 (part 1): Implement Db2 SQLSpec core helpers and exception mapping"
description: "Create src/py/vertebra/extensions/sqlspec/adapters/db2/core.py with DriverParameterProfile, StatementConfig builders, DB2Config normalization, identifier helpers, and map_db2_exception, plus unit tests in test_db2.py."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/db2/config.py:27-93"
  - "src/py/vertebra/db/adapters/db2/config.py:137-183"
  - "src/py/vertebra/db/adapters/db2/core.py:19-118"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:1-288"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:322-372"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:161-183"
  - "src/py/vertebra/extensions/sqlspec/statement.py:57-94"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/db2/core.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
estimated_loc: 240
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: db2-config
    resource: "repo:src/py/vertebra/db/adapters/db2/config.py::DB2Config"
    title: "Db2 native configuration and URL parser"
  - id: mssql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py::driver_profile"
    title: "Reference isolated adapter core module"
  - id: statement-cfg
    resource: "repo:src/py/vertebra/extensions/sqlspec/statement.py::build_cached_statement_config"
    title: "Cached StatementConfig builder"
tags:
  - sqlspec
  - db2
  - core
  - exceptions
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/db2/core.py` and seed `src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py` for GitHub issue `#409`. Keep `core.py` free of `vertebra.extensions.sqlspec.driver` and sibling adapter imports so `test_isolated_adapter_core_has_no_driver_or_sibling_imports` passes. Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/db2/config.py:27-93` — `DB2Config` fields, defaults, and TLS/Kerberos options.
- `src/py/vertebra/db/adapters/db2/config.py:137-183` — `DB2Config.from_url` and `from_dsn`.
- `src/py/vertebra/db/adapters/db2/core.py:19-118` — `DB2Core` normalizers and native module bridge.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:1-288` — imports, `driver_profile()`, `build_statement_config()`, identifier and row helpers, and `map_mssql_exception()`.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:322-372` — `build_connection_config()` keyword contract and unknown-key rejection.
- `src/py/vertebra/extensions/sqlspec/driver/config.py:161-183` — `_resolve_engine_config` calls `build_fn(connection_config=..., driver_features=..., broker=..., overrides=...)`.
- `src/py/vertebra/extensions/sqlspec/statement.py:57-94` — `build_cached_statement_config()`.

## Symbol & Signature Contracts

- **`driver_profile() -> DriverParameterProfile`**:
  - `name="vertebra_db2"`, `default_style=ParameterStyle.QMARK`, `supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_PYFORMAT}`, `default_execution_style=ParameterStyle.QMARK`, `supported_execution_styles={ParameterStyle.QMARK}`, `has_native_list_expansion=False`, `preserve_parameter_format=False`, `needs_static_script_compilation=False`, `allow_mixed_parameter_styles=False`, `preserve_original_params_for_many=False`, `json_serializer_strategy="helper"`, `custom_type_coercions=build_uuid_coercions(native=False)`, `default_dialect="db2"`, `extras={"json_serializer": encode_json, "json_deserializer": decode_json}`.
- **`build_statement_config(*, json_serializer: Callable[[Any], str] | None = None, json_deserializer: Callable[[str], Any] | None = None) -> StatementConfig`** and **`default_statement_config() -> StatementConfig`**:
  - Delegate to `build_cached_statement_config("db2", driver_profile, json_serializer=json_serializer, json_deserializer=json_deserializer)`.
- **`build_connection_config(connection_config: Mapping[str, Any] | None = None, driver_features: Mapping[str, Any] | None = None, broker: Any = None, overrides: Mapping[str, Any] | None = None) -> DB2Config`**:
  - This is the `build_fn` that `_AdapterLifecycleMixin._resolve_engine_config` calls with those four keywords.
  - Merge `connection_config`, then `overrides`. Flatten a mapping under `extra` with `setdefault`, and raise `ImproperConfigurationError` when `extra` is not a mapping.
  - Parse an ODBC `connection_string` (`DATABASE=...;HOSTNAME=...;PORT=...;UID=...;PWD=...;`) with `parse_odbc_connection_string` from `sqlspec.utils.config_tools`, mapping `DATABASE` -> `database`, `HOSTNAME` -> `host`, `PORT` -> `port`, `UID` -> `user`, `PWD` -> `password`, `SECURITY` -> `security`, and `CURRENTSCHEMA` -> `current_schema`. Explicit keys win over parsed keys.
  - Normalize aliases: `hostname` -> `host`, `uid` -> `user`, `pwd` -> `password`, `connect_timeout` (seconds) -> `connect_timeout_ms`, `ssl_server_certificate` -> `ca_pem` (encode `str` to `bytes`).
  - Pop `url` and `dsn` (`url` wins), drop `share_pool` and `driver`, and ignore `driver_features`.
  - Raise `ImproperConfigurationError("Unsupported DB2 pool/connection parameter(s): ...")` for keys outside `DB2Config.__struct_fields__`.
  - Set `broker` when it is not `None` and the merged keys do not already hold one.
  - Return `DB2Config.from_url(url, **kwargs)` when a non-empty URL is present, else `DB2Config(**kwargs)`.
- **Identifier & value helpers**:
  - `quote_db2_identifier(identifier: str) -> str`, `split_db2_table_name(identifier: str) -> tuple[str | None, str]` (upper-folding unquoted Db2 segments while preserving quoted case), `db2_table_ref(table_name: str) -> str`, `escape_sql_literal(value: str) -> str`, `db2_ensure_utc(value: datetime | str) -> datetime`, `db2_json_dict(raw: Any, deserializer: Callable[[str], Any]) -> dict[str, Any]`, `db2_row_value(row: Any, column: str, index: int) -> Any`, `is_db2_table_missing(exc: BaseException) -> bool`.
- **`map_db2_exception(exc: BaseException) -> Exception | None`**:
  - Return `None` if `isinstance(exc, SQLSpecError)`.
  - Map `NotSupportedError` -> `DialectNotSupportedError`, `QueryCancelledError` -> `OperationCancelledError`, `SerializationFailure` -> `SerializationConflictError`, `ConnectionFailure` -> `DatabaseConnectionError`.
  - Extract `sqlstate` (5-char attribute or `SQLSTATE=XXXXX` in message) and SQLCODE (`SQL0803N`, `SQL0204N`, `SQL0911N` reason codes):
    - `23505` / `-803` -> `UniqueViolationError`
    - `23503` / `-530` / `-531` / `-532` -> `ForeignKeyViolationError`
    - `23502` / `-407` -> `NotNullViolationError`
    - `23513` / `23514` / `-545` -> `CheckViolationError`
    - `40001` / `40P01` / `SQL0911N` (`reason code "2"` -> `DeadlockError`, `reason code "68"` -> `QueryTimeoutError`, else `SerializationConflictError`)
    - `57014` / `-952` -> `QueryTimeoutError`
    - `42704` / `-204` -> `NotFoundError`
    - `42xxx` -> `SQLParsingError`
    - `08xxx` -> `DatabaseConnectionError`
    - `28xxx` -> `PermissionDeniedError`
    - `22xxx` -> `DataError`
    - `57xxx` -> `OperationalError`

## Edge Cases & Error Semantics

- Reject empty `table_name` in `split_db2_table_name` with `ImproperConfigurationError`.
- Preserve `build_statement_config` codec isolation so mutating one `StatementConfig.parameter_config.type_coercion_map` or `json_serializer` never mutates subsequent `default_statement_config()` calls.
- Return `None` from `map_db2_exception` for unrecognized generic Python exceptions so `BaseSyncDriver` / `BaseAsyncDriver` fallback rules apply cleanly.

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py` verifying:
  - `driver_profile()`, `build_statement_config()`, `default_statement_config()` codec isolation, and `QMARK` default execution style.
  - `build_connection_config(connection_config=..., overrides=..., broker=...)` with `db2://` and `db2s://` URLs, ODBC `DATABASE=...;HOSTNAME=...;PORT=...;` strings, alias keys, unknown-key rejection, and `DB2Config` validation errors.
  - `split_db2_table_name()` upper-folding vs quoted identifiers and `is_db2_table_missing()`.
  - Parametrized `map_db2_exception()` cases covering SQLSTATEs, SQLCODEs, native `vertebra._vertebra` errors, and passthrough of existing `SQLSpecError`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/db2/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/db2/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/db2/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py -q --tb=short
```

## Acceptance Criteria

- [x] `adapters/db2/core.py` compiles isolated `StatementConfig` instances, parses `DB2Config` inputs, and translates Db2 SQLSTATE/SQLCODE/native errors accurately.
- [x] `core.py` imports neither `vertebra.extensions.sqlspec.driver` nor sibling adapters.
- [x] `ruff`, `mypy`, and `test_db2.py` pass with zero errors.

## Notes & Discoveries

None yet.
