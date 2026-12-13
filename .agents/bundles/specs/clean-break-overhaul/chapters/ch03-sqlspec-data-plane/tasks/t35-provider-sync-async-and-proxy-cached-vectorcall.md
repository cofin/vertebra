---
type: Task
id: "ch03:t35"
chapter_id: ch03-sqlspec-data-plane
title: "Emit positional rows from SQLSpec providers and wire cached-statement execution plus vectorcall hydration on Proxy*Driver"
description: "Update SQLSpecSyncProvider and SQLSpecAsyncProvider stream chunks to emit positional list[list[Any]] rows, update ProxySyncDriver and ProxyAsyncDriver to unpack positional rows, register set_cached_statement_executor, and override select/select_one/select_one_or_none with direct vectorcall hydration."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t15"
  - "ch03:t34"
read_set:
  - "src/py/vertebra/extensions/sqlspec/provider/_sync.py:165-275"
  - "src/py/vertebra/extensions/sqlspec/provider/_sync.py:390-448"
  - "src/py/vertebra/extensions/sqlspec/provider/_async.py:165-275"
  - "src/py/vertebra/extensions/sqlspec/provider/_async.py:390-459"
  - "src/py/vertebra/extensions/sqlspec/proxy.py:140-345"
  - "src/py/vertebra/extensions/sqlspec/proxy.py:855-1065"
  - "src/py/tests/unit/extensions/sqlspec/test_proxy.py:1-160"
files:
  - src/py/vertebra/extensions/sqlspec/provider/arrow.py
  - src/py/vertebra/extensions/sqlspec/provider/_sync.py
  - src/py/vertebra/extensions/sqlspec/provider/_async.py
  - src/py/vertebra/extensions/sqlspec/proxy.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
estimated_loc: 230
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 57b99760
sources:
  - id: provider-sync
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/_sync.py::SQLSpecSyncProvider"
    title: "Synchronous SQLSpec broker provider"
  - id: provider-async
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/_async.py::SQLSpecAsyncProvider"
    title: "Asynchronous SQLSpec broker provider"
  - id: sqlspec-proxy
    resource: "repo:src/py/vertebra/extensions/sqlspec/proxy.py::ProxySyncDriver"
    title: "SQLSpec broker proxy sync and async drivers"
tags:
  - sqlspec
  - provider
  - proxy
  - cached-executor
  - vectorcall
---

# Task ch03:t35: Emit positional rows from SQLSpec providers and wire cached-statement execution plus vectorcall hydration on `Proxy*Driver`

## Objective & Scope Boundary

Complete the positional-row broker protocol across `SQLSpecSyncProvider`, `SQLSpecAsyncProvider`, `ProxySyncDriver`, and `ProxyAsyncDriver`[^provider-sync][^provider-async][^sqlspec-proxy]. Register `set_cached_statement_executor` on both proxy drivers to skip repeated compilation, and hydrate `select`/`select_one`/`select_one_or_none` directly via vectorcall or `ArrowCursor.to_structs()` without intermediate dicts.

In scope:
- Updating `_read_stream_chunk` and `_op_select_one` / `_op_select_one_or_none` in `provider/_sync.py` and `provider/_async.py` so every RPC operation emits positional `list[list[Any]]` rows aligned with `columns`.
- Updating `ProxySyncDriver` and `ProxyAsyncDriver` in `src/py/vertebra/extensions/sqlspec/proxy.py`:
  - Register `self.set_cached_statement_executor(...)` in `__init__` wired to direct broker RPC `execute` / DML dispatch callables.
  - Decode positional `BrokerRPCResponse.rows` directly while keeping compatibility when a mock double returns dict rows.
  - Override `select`, `select_one`, and `select_one_or_none` to hydrate `msgspec.Struct` (via `vertebra._vertebra.hydrate_rows_vectorcall` / `hydrate_one_vectorcall` for inline positional rows and `ArrowCursor.to_structs(schema_type)` for spilled SHM Arrow responses) without intermediate dicts.
  - Support `execute(..., return_format="json_bytes" | "msgpack_bytes")` and `select_raw_json_value(...)` on both proxy drivers (delegating spilled `ArrowCursor` directly to `to_json_buffer()` / `to_msgpack_buffer()`).
- End-to-end provider-plus-proxy tests in `src/py/tests/unit/extensions/sqlspec/test_proxy.py`.

Out of scope:
- `BrokerRPCResponse` schema and `_BaseSQLSpecProvider` spill estimator (completed in `ch03:t34`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/provider/_sync.py:165-275`: `_op_stream_fetch`, `_op_execute`, `_op_select`, `_op_select_one`.
- `src/py/vertebra/extensions/sqlspec/provider/_sync.py:390-448`: `_read_stream_chunk` row extraction.
- `src/py/vertebra/extensions/sqlspec/provider/_async.py:165-275`: async RPC operation handlers.
- `src/py/vertebra/extensions/sqlspec/provider/_async.py:390-459`: async `_read_stream_chunk`.
- `src/py/vertebra/extensions/sqlspec/proxy.py:140-345`: `ProxySyncDriver` init, RPC dispatch, and `select*` methods.
- `src/py/vertebra/extensions/sqlspec/proxy.py:855-1065`: `ProxyAsyncDriver` init, RPC dispatch, and `select*` methods.
- `src/py/tests/unit/extensions/sqlspec/test_proxy.py:1-160`: proxy driver unit tests.

## Symbol & Signature Contracts

### `src/py/vertebra/extensions/sqlspec/provider/_sync.py` & `_async.py`

1. In `_read_stream_chunk(stream, batch_size)`:
   - Delegate directly to `_BaseSQLSpecProvider._finalize_stream_rows(stream, raw_rows, exhausted=exhausted, batch_size=batch_size)` (updated in `ch03:t34` to emit positional `list[Any]` rows aligned with `stream.columns`, avoiding duplicated normalization).
2. In `_op_select_one` and `_op_select_one_or_none`:
   - Pass row (and `columns` when available for positional rows) to `_ok_select_one_response` so `BrokerRPCResponse.rows` contains `[list_of_values]` and `BrokerRPCResponse.columns` contains column names.

### `src/py/vertebra/extensions/sqlspec/proxy.py` (`ProxySyncDriver` & `ProxyAsyncDriver`)

Because `ProxySyncDriver` and `ProxyAsyncDriver` inherit directly from `(_BaseProxyDriverMixin, SyncDriverAdapterBase)` / `(_BaseProxyDriverMixin, AsyncDriverAdapterBase)` rather than `BaseSyncDriver` / `BaseAsyncDriver` (`src/py/vertebra/extensions/sqlspec/proxy.py:141`, `src/py/vertebra/extensions/sqlspec/proxy.py:857`), explicitly import `BaseAsyncDriver` and `BaseSyncDriver` from `vertebra.extensions.sqlspec._driver.base` and define `@staticmethod def _map_proxy_exception(exc: Exception) -> SQLSpecError | None` on `_BaseProxyDriverMixin` (returning `exc` when `isinstance(exc, SQLSpecError)` and `None` otherwise so `_raise_for_error` exceptions propagate cleanly):

1. **Cached-statement executor**:
   - In `ProxySyncDriver.__init__`, register `self.set_cached_statement_executor(BaseSyncDriver._run_cached_statement, state=(self._rpc_cached_fetch_rows, self._rpc_cached_run_dml, self._map_proxy_exception), owner=ProxySyncDriver)`.
   - In `ProxyAsyncDriver.__init__`, register `self.set_cached_statement_executor(BaseAsyncDriver._run_cached_statement, state=(self._rpc_cached_fetch_rows, self._rpc_cached_run_dml, self._map_proxy_exception), owner=ProxyAsyncDriver)`.
   - `_rpc_cached_fetch_rows(sql, params=())` issues one `"execute"` RPC call and returns `(rows_as_tuples, tuple(resp.columns))` (handling spilled `is_arrow_shm` via `ArrowCursor.to_tuples()` and unpacking positional lists directly into tuples without creating dicts).
   - `_rpc_cached_run_dml(sql, params=())` issues one `"execute"` RPC call and returns `(resp.rowcount, None)`.
2. **Vectorcall `select`, `select_one`, `select_one_or_none`**:
   - When `schema_type is not None` and `is_struct_type(schema_type)` (or any typed target supported by `hydrate_rows_vectorcall` / `TypeCodecRegistry.compile(schema_type)`):
     - On spilled `resp.is_arrow_shm`: attach `ArrowCursor` over `resp.arrow_shm_name`, call `cursor.to_structs(schema_type)`, and release the SHM segment via `"arrow_release"` in `finally`.
     - On inline positional `resp.rows`: call `vertebra._vertebra.hydrate_rows_vectorcall(schema_type, resp.rows, tuple(resp.columns))` for `select` and `vertebra._vertebra.hydrate_one_vectorcall(schema_type, resp.rows[0], tuple(resp.columns))` for `select_one` / `select_one_or_none` (matching `src/rs/vertebra-py/src/msgspec_bridge.rs:1020-1055` and `src/py/vertebra/_vertebra.pyi:946-955`, executing Rust `ColumnPermutationPlan` positional vectorcall hydration inside `msgspec_bridge.rs` rather than referencing Rust-private `ColumnPermutationPlan` from Python).
     - Enforce `select_one` (0 rows -> `NotFoundError`, > 1 row -> `MultipleResultsFoundError`) and `select_one_or_none` (0 rows -> `None`, > 1 row -> `MultipleResultsFoundError`).
3. **`execute` `@overload` signatures, `return_format`, and `select_raw_json_value`**:
   - Declare the exact three `@overload` signatures from `ch03:t16` on both `ProxySyncDriver.execute` and `ProxyAsyncDriver.execute`:
     - `@overload` (`return_format: None = None`, `json_decode_mode: Literal["decode", "raw"] = "decode"`, omitting `response_status` so named `:status` SQL bind kwargs pass straight into `**kwargs`) returning `SQLResult`.
     - `@overload` (`*, return_format: Literal["json_bytes"]`, `json_decode_mode: Literal["decode", "raw"] = "decode"`, `response_status: int = 200`) returning `RawJsonResponse`.
     - `@overload` (`*, return_format: Literal["msgpack_bytes"]`, `json_decode_mode: Literal["decode", "raw"] = "decode"`, `response_status: int = 200`) returning `RawMsgPackResponse`.
     - Implementation accepting `return_format: Literal["json_bytes", "msgpack_bytes"] | None = None`, `json_decode_mode: Literal["decode", "raw"] = "decode"`, and `response_status: int = 200`.
   - For spilled `ArrowCursor`, call `cursor.to_json_buffer(status=response_status)` / `cursor.to_msgpack_buffer(status=response_status)` before releasing SHM; for inline rows encode into `RawJsonResponse(payload, status=response_status)` / `RawMsgPackResponse(payload, status=response_status)`.
   - Add `select_raw_json_value(self, statement, /, *parameters, statement_config=None, response_status=200, **kwargs) -> RawJsonResponse` on both `ProxySyncDriver` and `ProxyAsyncDriver` matching `BaseSyncDriver.select_raw_json_value` semantics.

Validate shared memory ownership before release, and keep positional responses usable without PyArrow. Native and proxy drivers inherit common overloads from SyncProjection and AsyncProjection.

## Edge Cases & Error Semantics

- **Legacy dict-row test double**: Because `BrokerRPCResponse.rows` keeps `list[list[Any] | dict[str, Any]]`, if an external mock transport returns `resp.rows = [{"id": 1}]`, proxy unpacking detects `isinstance(first, Mapping)` and extracts `[row.get(c) for c in cols]` before passing positional sequences to `hydrate_rows_vectorcall`.
- **SHM leak prevention on hydration error**: If `cursor.to_structs(schema_type)` raises `ValidationError` or `TypeError` (e.g., schema mismatch), the `finally` block must still issue `"arrow_release"` so the POSIX SHM segment unlinks.
- **Stream fetch (`select_stream` / paged fetch)**: Unpacks positional chunk rows identically to `select`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/extensions/sqlspec/test_proxy.py`:
  - `test_proxy_sync_and_async_cached_statement_executor_hits`: execute the same parameterized statement twice through `ProxySyncDriver` and `ProxyAsyncDriver` backed by `SQLSpecSyncProvider` / `SQLSpecAsyncProvider` and verify cached-statement hits succeed with positional rows.
  - `test_proxy_select_vectorcall_inline_and_spilled_arrow_structs`: test `select`, `select_one`, and `select_one_or_none` with `msgspec.Struct` (including reordered columns) for both inline positional responses and spilled VTBARROW SHM responses (verifying SHM release on success and on schema error).
  - `test_proxy_execute_return_format_json_and_msgpack`: verify `return_format="json_bytes"` and `"msgpack_bytes"` with `response_status` return `RawJsonResponse` and `RawMsgPackResponse` for inline and spilled queries, and confirm named `:status` SQL bind kwargs pass through `execute` and `select` unshadowed.
  - `test_proxy_stream_fetch_positional_chunks`: verify streamed chunks arrive as positional sequences and materialize expected rows.

Use t16 projection helpers and existing cached executor signatures, then verify both driver paths before closing.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/provider/_sync.py src/py/vertebra/extensions/sqlspec/provider/_async.py src/py/vertebra/extensions/sqlspec/proxy.py src/py/tests/unit/extensions/sqlspec/test_proxy.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/provider/_sync.py src/py/vertebra/extensions/sqlspec/provider/_async.py src/py/vertebra/extensions/sqlspec/proxy.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short
```

## Acceptance Criteria

- [x] `SQLSpecSyncProvider` and `SQLSpecAsyncProvider` emit positional `list[list[Any]]` rows across `execute`, `select`, `select_one`, and `stream_fetch`.
- [x] `ProxySyncDriver` and `ProxyAsyncDriver` register `set_cached_statement_executor` using `BaseSyncDriver._run_cached_statement` / `BaseAsyncDriver._run_cached_statement` and `_map_proxy_exception`, hydrate `msgspec.Struct` via `hydrate_rows_vectorcall(schema_type, ...)` / `hydrate_one_vectorcall(schema_type, ...)` (inline) and `ArrowCursor.to_structs` (spilled), and declare `@overload` `execute(..., return_format=..., response_status=200)` plus `select_raw_json_value(..., response_status=200)` passing `mypy`.
- [x] `ruff check`, `mypy`, and `test_proxy.py` pass.

## Notes & Discoveries

- Ensure `ProxySyncDriver` / `ProxyAsyncDriver` release SHM segments inside `try ... finally` on both success and `schema_type` conversion failure.
