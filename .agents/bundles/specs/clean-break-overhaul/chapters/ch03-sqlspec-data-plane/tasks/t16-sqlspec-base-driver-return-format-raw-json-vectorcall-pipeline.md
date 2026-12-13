---
type: Task
id: "ch03:t16"
chapter_id: ch03-sqlspec-data-plane
title: "Add return_format, json_decode_mode='raw', select_raw_json_value(), vectorcall select*, cached StoragePipeline, and centralized StatementConfig"
description: "Extend BaseSyncDriver and BaseAsyncDriver with @overload execute(..., return_format=..., json_decode_mode=...), select_raw_json_value(), Rust hydrate_rows_vectorcall/hydrate_one_vectorcall select*, and lock-guarded registry-cached StoragePipeline; centralize lock-guarded build_cached_statement_config and native_statement_config in extensions/sqlspec/_driver/config.py."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t04"
  - "ch03:t15"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:100-231"
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:746-881"
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:882-1018"
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:1258-1359"
  - "src/py/vertebra/extensions/sqlspec/_driver/config.py:1-121"
  - "src/py/vertebra/extensions/sqlspec/_driver/__init__.py:1-85"
  - "src/py/tests/unit/extensions/sqlspec/test_driver.py:1-164"
  - "src/py/tests/unit/extensions/sqlspec/test_cache_hit.py:1-140"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py
  - src/py/vertebra/extensions/sqlspec/_driver/projection.py
  - src/py/vertebra/extensions/sqlspec/storage.py
  - src/py/vertebra/extensions/sqlspec/_driver/base.py
  - src/py/vertebra/extensions/sqlspec/_driver/config.py
  - src/py/vertebra/extensions/sqlspec/_driver/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
estimated_loc: 270
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9600444c
sources:
  - id: sqlspec-base-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver"
    title: "SQLSpec base sync and async driver execution and cached executor"
  - id: sqlspec-driver-config
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/config.py::SyncAdapterConfig"
    title: "Shared SQLSpec adapter configuration and pool lifecycle"
tags:
  - sqlspec
  - base-driver
  - direct-serialization
  - vectorcall
  - statement-config
---

# Task ch03:t16: Add `return_format`, `json_decode_mode="raw"`, `select_raw_json_value()`, vectorcall `select*`, cached `StoragePipeline`, and centralized `StatementConfig`

## Objective & Scope Boundary

Deliver the central SQLSpec data-plane API on `BaseSyncDriver` and `BaseAsyncDriver` (`@overload` `execute(..., return_format=..., json_decode_mode=...)`, `select_raw_json_value(...)`, Rust vectorcall-backed `select`/`select_one`/`select_one_or_none`, and lock-guarded registry-cached `StoragePipeline`) and centralize lock-guarded `build_cached_statement_config` plus `native_statement_config` using Vertebra codecs in `extensions/sqlspec/_driver/config.py`[^sqlspec-base-driver][^sqlspec-driver-config].

In scope:
- Adding lock-guarded `build_cached_statement_config` (accepting `DriverParameterProfile | Callable[[], DriverParameterProfile]`) and centralized `native_statement_config` (replacing the four duplicated copies in `postgres`, `oracle`, `sqlite`, and `spanner`), both keyed with `get_cache_config().compiled_cache_enabled`, in `src/py/vertebra/extensions/sqlspec/_driver/config.py` and re-exporting both from `src/py/vertebra/extensions/sqlspec/_driver/__init__.py`.
- Overriding `execute` (with `@overload` signatures preserving `SQLResult` return typing for default calls), `select`, `select_one`, `select_one_or_none` (hydrating via `vertebra._vertebra.hydrate_rows_vectorcall` / `hydrate_one_vectorcall` when `native_driver.fetch_structs` is unavailable), and adding `select_raw_json_value` on both `BaseSyncDriver` and `BaseAsyncDriver` in `src/py/vertebra/extensions/sqlspec/_driver/base.py`.
- Store the two pipelines on each ObjectStoreRegistry. SQLSpec storage registries cannot be weakly referenced, and the pipelines retain them.
- Unit tests in `test_driver.py` and `test_cache_hit.py`.

Out of scope:
- Migrating individual dialect `core.py` and ADK files to `build_cached_statement_config` / `native_statement_config` and Vertebra codecs (owned by `ch03:t22`–`ch03:t27`, `ch03:t32`).
- Mirroring `execute` `@overload` signatures on `OracleSyncDriver` / `OracleAsyncDriver` (owned by `ch03:t19`).
- Wiring `ProxySyncDriver` / `ProxyAsyncDriver` (owned by `ch03:t35`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_driver/base.py:100-231`: `BaseSyncDriver.__slots__`, `__init__`, `dispatch_execute`, and `select_to_arrow`.
- `src/py/vertebra/extensions/sqlspec/_driver/base.py:746-881`: `_single_call_pair`, `_cache_hit_callables`, `_run_cached_statement`, `_storage_pipeline`, and `_hydrate_rows_schema`.
- `src/py/vertebra/extensions/sqlspec/_driver/base.py:882-1018`: `BaseAsyncDriver.__slots__`, `__init__`, and async execution methods.
- `src/py/vertebra/extensions/sqlspec/_driver/base.py:1258-1359`: async `_cache_hit_callables`, `_run_cached_statement`, and `_storage_pipeline`.
- `src/py/vertebra/extensions/sqlspec/_driver/config.py:1-121`: shared adapter config module imports and helpers.
- `src/py/vertebra/extensions/sqlspec/_driver/__init__.py:1-85`: public `_driver` re-exports.
- `src/py/tests/unit/extensions/sqlspec/test_driver.py:1-164`: base driver unit tests.
- `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py:1-140`: cached statement executor unit tests.

## Symbol & Signature Contracts

### `src/py/vertebra/extensions/sqlspec/_driver/config.py` & `__init__.py`

Define a module-level lock `_STATEMENT_CONFIG_LOCK: Final[threading.Lock] = threading.Lock()` protecting two shared caches (for free-threaded 3.14t/3.15t safety per `FFI-05`/`PERF-07`), both keying on `compiled_cache_enabled = bool(get_cache_config().compiled_cache_enabled)` so runtime cache-setting toggles never return stale `enable_caching` state:
```python
def build_cached_statement_config(
    dialect: str,
    profile: DriverParameterProfile | Callable[[], DriverParameterProfile],
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str | bytes | bytearray | memoryview], Any] | None = None,
    custom_type_coercions: Mapping[type[Any], Callable[[Any], Any]] | None = None,
    output_transformer: Callable[[str, Any], tuple[str, Any]] | None = None,
    **extra_overrides: Any,
) -> StatementConfig:
    """Return a lock-guarded cached StatementConfig using Vertebra encode_json and decode_json by default."""

def native_statement_config(
    dialect: str,
    parameter_style: ParameterStyle,
    *,
    default_style: ParameterStyle = ParameterStyle.QMARK,
    supported_styles: Collection[ParameterStyle] | None = None,
    supported_execution_styles: Collection[ParameterStyle] | None = None,
    preserve_parameter_format: bool = True,
    allow_mixed_parameter_styles: bool = False,
    type_coercion_map: Mapping[type[Any], Callable[[Any], Any]] | None = None,
    enable_caching: bool | None = None,
    **overrides: Any,
) -> StatementConfig:
    """Construct or return a lock-guarded cached native StatementConfig for adapters without a DriverParameterProfile."""
```
- `build_cached_statement_config`:
  - Accepts either a `DriverParameterProfile` instance (such as `duckdb.core.driver_profile`) or a zero-arg callable factory (`Callable[[], DriverParameterProfile]`).
  - Uses `encode_json` and `decode_json` from `vertebra.utils.serializers` by default.
  - When all optional override arguments (`json_serializer`, `json_deserializer`, `custom_type_coercions`, `output_transformer`, `extra_overrides`) are omitted, caches under `_STATEMENT_CONFIG_LOCK` keyed by `(dialect, profile if callable(profile) else id(profile), compiled_cache_enabled)`. Keep a strong reference to the profile in each identity-keyed entry to prevent ID reuse. Bypass caching when a callable key is unhashable.
- `native_statement_config`:
  - Replaces the four duplicated `native_statement_config` implementations across `postgres/core.py`, `oracle/core.py`, `sqlite/core.py`, and `spanner/core.py`.
  - Computes `caching = bool(get_cache_config().compiled_cache_enabled) if enable_caching is None else bool(enable_caching)`.
  - Wires `json_serializer=encode_json` and `json_deserializer=decode_json` defaults onto `ParameterStyleConfig` / `StatementConfig` when not overridden.
  - When `not overrides` and `type_coercion_map` is `None` or contains hashable `(type, callable)` items, caches under `_STATEMENT_CONFIG_LOCK` keyed by `(dialect, parameter_style, default_style, frozenset(input_styles), frozenset(exec_styles), preserve_parameter_format, allow_mixed_parameter_styles, tuple(type_coercion_map.items()) if type_coercion_map else (), caching)`.
- Re-export both `build_cached_statement_config` and `native_statement_config` in `extensions/sqlspec/_driver/__init__.py`.

### `src/py/vertebra/extensions/sqlspec/_driver/base.py` (`BaseSyncDriver` & `BaseAsyncDriver`)

1. **`execute`** (with `@overload` signatures preserving `SyncDriverAdapterBase.execute` / `AsyncDriverAdapterBase.execute` Liskov compatibility, `SQLResult` return typing for default calls, and unshadowed `:status` named SQL bind kwargs):
   ```python
   @overload
   def execute(
       self,
       statement: Statement | QueryBuilder,
       /,
       *parameters: StatementParameters | StatementFilter,
       statement_config: StatementConfig | None = None,
       return_format: None = None,
       json_decode_mode: Literal["decode", "raw"] = "decode",
       **kwargs: Any,
   ) -> SQLResult: ...

   @overload
   def execute(
       self,
       statement: Statement | QueryBuilder,
       /,
       *parameters: StatementParameters | StatementFilter,
       statement_config: StatementConfig | None = None,
       return_format: Literal["json_bytes"],
       json_decode_mode: Literal["decode", "raw"] = "decode",
       response_status: int = 200,
       **kwargs: Any,
   ) -> RawJsonResponse: ...

   @overload
   def execute(
       self,
       statement: Statement | QueryBuilder,
       /,
       *parameters: StatementParameters | StatementFilter,
       statement_config: StatementConfig | None = None,
       return_format: Literal["msgpack_bytes"],
       json_decode_mode: Literal["decode", "raw"] = "decode",
       response_status: int = 200,
       **kwargs: Any,
   ) -> RawMsgPackResponse: ...

   def execute(
       self,
       statement: Statement | QueryBuilder,
       /,
       *parameters: StatementParameters | StatementFilter,
       statement_config: StatementConfig | None = None,
       return_format: Literal["json_bytes", "msgpack_bytes"] | None = None,
       json_decode_mode: Literal["decode", "raw"] = "decode",
       **kwargs: Any,
   ) -> SQLResult | RawJsonResponse | RawMsgPackResponse: ...
   ```
   Declare the matching `async def execute` `@overload` trio on `BaseAsyncDriver`.
   - Keep `response_status` explicit in the two response overloads. In the implementation take `kwargs.pop("response_status", 200)` only when a response format is selected. Plain execution preserves both `:status` and `:response_status` SQL binds.
   - Validate `return_format in (None, "json_bytes", "msgpack_bytes")` and `json_decode_mode in ("decode", "raw")`, raising `ValueError` on unknown values.
   - When `return_format is None` and `json_decode_mode == "decode"`: delegate directly to `super().execute(statement, *parameters, statement_config=statement_config, **kwargs)` with zero overhead on the existing cached-statement path.
   - When `return_format == "json_bytes"` or `"msgpack_bytes"`:
     - Compile `(sql, params)` once via `self.prepare_statement(...)` / `self._compiled_sql(...)` only on the direct path. Let the fallback compile its own input once.
     - If `self.native_driver` exposes `fetch_json_bytes` / `fetch_msgpack_bytes` (Postgres, SQLite, DuckDB), invoke it directly under `handle_database_exceptions()` with `status=response_status` and return the zero-copy `RawJsonResponse` / `RawMsgPackResponse`.
     - Otherwise execute via `super().execute(...)`, extract rows and columns, encode via `encode_json_bytes` / `encode_msgpack_bytes`, and wrap in `RawJsonResponse(payload, status=response_status)` / `RawMsgPackResponse(payload, status=response_status)` so every SQLSpec dialect supports `return_format`.
   - When `return_format is None` and `json_decode_mode == "raw"`:
     - If `self.native_driver` supports `json_decode_mode="raw"` on its single-call fetch method (`execute_with_description` or `_fetch_rows`), call it and return `SQLResult` containing `msgspec.Raw` values for JSON columns; otherwise execute normally and wrap detected JSON string cells in `msgspec.Raw` on fallback dialects.
2. **`select_raw_json_value`**:
   ```python
   def select_raw_json_value(
       self,
       statement: Statement | QueryBuilder,
       /,
       *parameters: StatementParameters | StatementFilter,
       statement_config: StatementConfig | None = None,
       response_status: int = 200,
       **kwargs: Any,
   ) -> RawJsonResponse: ...
   ```
   - Compiles SQL and calls `native_driver.fetch_raw_json_value(sql, params, status=response_status)` when available.
   - Raises `NotFoundError` when 0 rows return (matching `select_one` / `select_value` semantics).
   - Fallback for drivers without native `fetch_raw_json_value`: runs `select_value(...)`; if `None` returns `RawJsonResponse(b"null", status=response_status)`, if `isinstance(val, msgspec.Raw)` returns `RawJsonResponse(bytes(val), status=response_status)`, if `isinstance(val, (bytes, bytearray, memoryview))` wraps directly with `status=response_status`, if `isinstance(val, str)` wraps UTF-8 bytes directly with `status=response_status`, else encodes via `encode_json_bytes(val)` with `status=response_status`.
3. **Direct positional vectorcall `select`, `select_one`, `select_one_or_none`**:
   - Override all three on `BaseSyncDriver` and `BaseAsyncDriver` preserving exact upstream signatures (`statement, /, *parameters, schema_type=None, statement_config=None, json_decode_mode="decode", **kwargs`).
   - When `schema_type is not None` and `is_struct_type(schema_type)` (or any typed target supported by `hydrate_rows_vectorcall` / `TypeCodecRegistry.compile(schema_type)` from `ch02:t09`):
     - If `self.native_driver` exposes `fetch_structs` and no custom result/observability hook prevents direct execution, call `native_driver.fetch_structs(sql, params, schema_type, json_decode_mode=json_decode_mode)` directly (0 intermediate dicts).
     - Otherwise fetch positional `(rows, columns)` via the single-call fetch path and call `vertebra._vertebra.hydrate_rows_vectorcall(schema_type, rows, columns)` for `select` and `vertebra._vertebra.hydrate_one_vectorcall(schema_type, rows[0], columns)` for `select_one` / `select_one_or_none` (matching `src/rs/vertebra-py/src/msgspec_bridge.rs:1020-1055` and `src/py/vertebra/_vertebra.pyi:946-955`, never referencing Rust-private `ColumnPermutationPlan` from Python).
   - Enforce `select_one` (raise `NotFoundError` on 0 rows, multi-row error matching upstream `sqlspec.exceptions` on `> 1` rows) and `select_one_or_none` (return `None` on 0 rows, raise on `> 1` rows).
   - When `schema_type is None` and `json_decode_mode == "decode"`: delegate directly to `super().select(...)` / `super().select_one(...)` / `super().select_one_or_none(...)`.
4. **Lock-guarded cached `StoragePipeline` (`_storage_pipeline`)**:
   - Synchronize registry and pipeline construction. Disable the unbounded per-destination cache on shared pipelines so alias changes take effect immediately.
   - In `_storage_pipeline(self)` (when `self.storage_pipeline_factory is None`), resolve `registry = storage_mod.get_object_store_registry()`, check/populate the corresponding `WeakKeyDictionary` under `with _STORAGE_PIPELINE_LOCK:`, and return the cached pipeline instance safely across free-threaded 3.14t/3.15t threads without adding dynamic attributes to `BaseSyncDriver` / `BaseAsyncDriver` (`__slots__`).

Cache bounded private parameter templates and build isolated StatementConfig instances. SQLSpec freeze() does not protect public assignments or mutable coercions. Native projection requires unchanged execution hooks, inactive observers and no auto-begin transaction requirement.

Share response conversion, status validation and raw JSON fallback in _driver/projection.py with t35. Validate opaque JSON text before returning it as application/json.

## Edge Cases & Error Semantics

- **Invalid `return_format` or `json_decode_mode`**: Raise `ValueError` immediately before executing SQL.
- **Dynamic `compiled_cache_enabled` toggle**: Flipping `get_cache_config().compiled_cache_enabled` between `True` and `False` returns a `StatementConfig` reflecting the updated `enable_caching` flag instead of a stale cached instance.
- **DML statement passed to `execute(..., return_format="json_bytes")`**: Returns `RawJsonResponse(b"[]", status=response_status)` without crashing when no rows are returned.
- **Named `:status` SQL bind kwarg**: `driver.execute("SELECT * FROM jobs WHERE status = :status", status="PENDING")` and `driver.select(..., status="PENDING")` bind `:status` via `**kwargs` without colliding with `response_status`.
- **Exception mapping**: All direct `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and `fetch_structs` paths run inside `with self.handle_database_exceptions()` so native driver errors map to SQLSpec exception types identically to `super().execute()`.
- **Custom `schema_type` (Pydantic model, `kw_only=True` Struct, middle-omitted defaults, custom callable)**: Handled transparently by Rust `hydrate_rows_vectorcall` / `hydrate_one_vectorcall` or falls back through `super().select(..., schema_type=schema_type)`.
- **`select_raw_json_value` with 0 rows vs. 1 row containing SQL `NULL`**: 0 rows raises `NotFoundError`; 1 row containing `NULL` returns `RawJsonResponse(b"null", status=response_status)`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/extensions/sqlspec/test_driver.py`:
  - `test_execute_return_format_json_and_msgpack_sqlite_and_duckdb_sync_and_async`: verify `RawJsonResponse` and `RawMsgPackResponse` return exact bytes and `response_status` via direct Rust path and fallback path, and verify named `:status` SQL bind kwargs (`status="PENDING"`) pass through `execute` and `select` without shadowing. Bind `:response_status` on plain `execute` with both a string and `None`.
  - `test_execute_json_decode_mode_raw_and_select_raw_json_value`: verify `msgspec.Raw` cells on `json_decode_mode="raw"`, `select_raw_json_value` returning verbatim `RawJsonResponse`, `NULL` -> `b"null"`, and 0 rows -> `NotFoundError`.
  - `test_select_vectorcall_struct_hydration_sync_and_async`: verify `select`, `select_one`, and `select_one_or_none` hydrate `msgspec.Struct` (including reordered columns, middle-omitted defaults, and `kw_only=True`) via native `fetch_structs` and via `hydrate_rows_vectorcall`/`hydrate_one_vectorcall` fallback, enforcing 0-row / multi-row errors.
  - `test_storage_pipeline_cached_per_registry_thread_safe`: verify repeated `_storage_pipeline()` calls return the exact same object identity across threads while switching registries returns a distinct cached instance.
  - `test_build_cached_statement_config_and_native_statement_config_cache_invalidation`: verify memoization for both `DriverParameterProfile` instances and callables, `native_statement_config` memoization, Vertebra `encode_json`/`decode_json` defaults, and distinct cached entries when `get_cache_config().compiled_cache_enabled` flips between `True` and `False`.
- `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py`:
  - Verify standard `execute()` without `return_format` continues hitting the cached statement executor with zero regression.

Begin with the shared configuration helpers and tests. Validate direct execution against all three rebuilt native clients before closing the task.

Use the active connection for every native projection. Verify a released driver cannot execute on another session. Preserve custom result hooks on repeat calls and require exactly one row and one column for a JSON scalar.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/_driver/base.py src/py/vertebra/extensions/sqlspec/_driver/config.py src/py/vertebra/extensions/sqlspec/_driver/__init__.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/_driver/base.py src/py/vertebra/extensions/sqlspec/_driver/config.py src/py/vertebra/extensions/sqlspec/_driver/__init__.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py -q --tb=short
```

## Acceptance Criteria

- [x] `BaseSyncDriver.execute` and `BaseAsyncDriver.execute` declare `@overload` signatures mapping `return_format: None = None -> SQLResult` (omitting `response_status` so `:status` SQL binds stay unshadowed), `Literal["json_bytes"] -> RawJsonResponse`, and `Literal["msgpack_bytes"] -> RawMsgPackResponse` (with `response_status: int = 200`), passing `mypy --strict`.
- [x] `select`, `select_one`, and `select_one_or_none` use native `fetch_structs` or `vertebra._vertebra.hydrate_rows_vectorcall(schema_type, rows, columns)` / `hydrate_one_vectorcall(schema_type, rows[0], columns)` without referencing Rust-private `ColumnPermutationPlan` in Python.
- [x] `extensions/sqlspec/_driver/config.py` exports lock-guarded `build_cached_statement_config` (accepting `DriverParameterProfile | Callable`) and `native_statement_config`, both keyed with `compiled_cache_enabled`.
- [x] Cache storage pipelines under a lock per registry without holding destinations or stale aliases.
- [x] `ruff check`, `mypy`, `test_driver.py`, and `test_cache_hit.py` pass.

## Notes & Discoveries

- Confirm exact upstream SQLSpec exception classes (`NotFoundError`, `ImproperConfigurationError`, or `ValueError` for multiple rows) in `sqlspec.exceptions` so `select_one` and `select_one_or_none` match upstream SQLSpec behavior identically.
