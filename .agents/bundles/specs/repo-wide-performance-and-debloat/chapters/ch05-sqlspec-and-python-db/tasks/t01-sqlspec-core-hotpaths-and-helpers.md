---
type: Task
id: "ch05:t01"
chapter_id: ch05-sqlspec-and-python-db
title: "Optimize SQLSpec core driver hot paths, zero-middleware config, fused sessions, and shared helpers"
description: "Delete pass-through replica methods on Sync/AsyncAdapterConfig, add guarded _stmt_cache projection fast paths, fuse 12-engine provide_session(), guard _execute_many_hit_executor, and create driver/_helpers.py."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/extensions/sqlspec/driver/config.py
  - src/py/vertebra/extensions/sqlspec/driver/base.py
  - src/py/vertebra/extensions/sqlspec/driver/contexts.py
  - src/py/vertebra/extensions/sqlspec/driver/projection.py
  - src/py/vertebra/extensions/sqlspec/driver/__init__.py
  - src/py/vertebra/extensions/sqlspec/native.py
  - src/py/vertebra/server/dispatch/batch.py
files:
  - src/py/vertebra/extensions/sqlspec/driver/config.py
  - src/py/vertebra/extensions/sqlspec/driver/base.py
  - src/py/vertebra/extensions/sqlspec/driver/contexts.py
  - src/py/vertebra/extensions/sqlspec/driver/projection.py
  - src/py/vertebra/extensions/sqlspec/driver/_helpers.py
  - src/py/vertebra/extensions/sqlspec/driver/__init__.py
  - src/py/vertebra/extensions/sqlspec/native.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_config_generics.py
estimated_loc: 950
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:58:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 05 specification and shared contracts"
  - id: sqlspec-cfg
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig
    title: "Pass-through replica methods forcing supports_read_routing=True"
  - id: sqlspec-base
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver
    title: "SQLSpec base drivers, projections, commit, and _arrow_cursor_to_pyarrow"
  - id: sqlspec-ctx
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/contexts.py::InitializedConnections
    title: "SQLSpec connection/session contexts and InitializedConnections"
  - id: sqlspec-proj
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/projection.py
    title: "SQLSpec projection helpers and _prepare_raw_select_hit"
  - id: sqlspec-native
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_ActiveSessionHandle
    title: "SQLSpecPlugin middleware registration and active session handle"
tags:
  - performance
  - sqlspec
  - python
  - caching
  - sessions
---

# Optimize SQLSpec Core Hot Paths and Helpers

## Objective & Scope Boundary

Deliver SQLSpec's core +30–65%+ hot-path speedups and establish the shared base foundations (`driver/_helpers.py`, declarative `derive_pool`/replica parser, pure driver/context mixins) consumed by Wave 2 adapter tasks[^ch-spec].

Changes stay strictly inside `extensions/sqlspec/driver/` and `extensions/sqlspec/native.py`. Do not modify `adapters/*`, `proxy/*`, `provider/*`, `store.py`, `litestar.py`, `events.py`, `leases.py`, `statement.py`, `reconcile.py`, or `storage.py`.

## Bounded Read Manifest

- `../spec.md` — Shared contracts for guarded `_stmt_cache` projections, fused `provide_session()`, `_execute_many_hit_executor`, and `driver/_helpers.py`[^ch-spec].
- `src/py/vertebra/extensions/sqlspec/driver/config.py` — Inspect `SyncAdapterConfig.provide_replica_session`, `AsyncAdapterConfig.provide_replica_session`, `_AdapterLifecycleMixin._resolve_share_pool`, and `_AdapterLifecycleMixin`[^sqlspec-cfg].
- `src/py/vertebra/extensions/sqlspec/driver/base.py` — Inspect `_projection_query`, `_uses_standard_dispatch`, `BaseSyncDriver.{commit,_map_native_database_exception,_callable_accepts_param,_coerce_arrow_payload,_cache_hit_owner}`, `BaseAsyncDriver.{commit,_cache_hit_owner}`, and `_arrow_cursor_to_pyarrow`[^sqlspec-base].
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py` — Inspect `InitializedConnections`, `_AdapterSyncConnectionContext`, `_AdapterSyncSessionContext.__enter__`, and `_AdapterAsyncSessionContext.__aenter__`[^sqlspec-ctx].
- `src/py/vertebra/extensions/sqlspec/driver/projection.py` — Inspect `_prepare_raw_select_hit`, `SyncProjection._try_raw_select_hit`, and `AsyncProjection._try_raw_select_hit`[^sqlspec-proj].
- `src/py/vertebra/extensions/sqlspec/native.py` — Inspect `_ActiveSessionHandle` and `_SQLSpecRoutingMiddleware` registration[^sqlspec-native].

## Contracts & Edge Cases

- **Zero-middleware replica config (`src/py/vertebra/extensions/sqlspec/driver/config.py`)**: Delete the runtime pass-through `provide_replica_session`, `provide_routing_session`, and `provide_replica_connection` methods on `SyncAdapterConfig` and `AsyncAdapterConfig` (retain `if TYPE_CHECKING:` signatures only if needed by mypy/pyright) so upstream `supports_read_routing` returns `False` when `has_replicas=False` across all 12 adapters[^sqlspec-cfg][^sqlspec-native]. Add declarative `derive_pool` / replica parser helpers and cache pool dispatch mode, `reset_session_on_release`, and `on_connection_create` on config. Preserve `ch01:t06`'s `_AdapterLifecycleMixin._resolve_share_pool` `:memory:` `share_pool=False` default (defaulting `:memory:` / `file::memory:` targets to `share_pool=False` unless explicitly enabled).
- **Guarded `_stmt_cache` projection fast paths (`driver/base.py`, `driver/projection.py`)**: Add a shared cache-hit lookup before `_projection_query` across `select_structs`, `select_raw_json_value`, `return_format` (`json_bytes`/`msgpack_bytes`), `select_to_arrow`, and `stream_arrow_batches`[^ch-spec][^sqlspec-base]. Enforce all guards from `../spec.md` including `_CLOSED_CONNECTION` identity check (replacing `type(driver.connection).__name__ == "_ClosedConnection"` in `src/py/vertebra/extensions/sqlspec/driver/projection.py::_prepare_raw_select_hit`)[^sqlspec-proj]. Update `SyncProjection._try_raw_select_hit` and `AsyncProjection._try_raw_select_hit` to pass `expected_execute=driver._cache_hit_owner().execute` so `Oracle*Driver` hits `_raw_select_executor` while keeping its public `execute(..., suspend_on_success=...)`. Consume the opt-in `list_names=True` / `fetch_rows_list_names` native method from `ch03:t04`/`ch03:t05` on SQLSpec raw-select paths while preserving non-breaking `tuple[str, ...]` on default `fetch_rows`. Require `returns_rows=True` for `select_structs` and `json_decode_mode="raw"`, NOT for `return_format="json_bytes"|"msgpack_bytes"`. Replace `self._project()` context manager with direct `try/except`; pre-bind native callables with `_mark_closed()` clearing AND `self.connection is self._bound_connection` verification; fast-path `isinstance(schema_type, type) and issubclass(schema_type, msgspec.Struct)` ahead of `is_struct_type`; skip `validate_projection(None, "decode")`.
- **Fused 12-engine `provide_session()` (`driver/contexts.py`, `driver/base.py`, `native.py`)**: Fuse connection+session contexts whenever `conn_ctx_cls.__enter__ is _AdapterSyncConnectionContext.__enter__` (and async `__aenter__` equivalent). Make `InitializedConnections.__contains__` lock-free via copy-on-write dict swap on `add`/`clear`/`_discard`[^sqlspec-ctx]. Precompute `_standard_dispatch: ClassVar[bool]` in `__init_subclass__`; lazy-allocate `_exception_handler`; drop duplicate `_raw_select_state` (reuse `_cache_hit_state`); skip `dict(self._config.driver_features)` copy in `src/py/vertebra/extensions/sqlspec/driver/contexts.py::_AdapterSyncSessionContext.__enter__` and `_AdapterAsyncSessionContext.__aenter__`; check `driver._open_streams is not None` directly. In `_ActiveSessionHandle`, bind sync vs async commit/rollback once at checkout (skipping per-request `_maybe_await` while still calling `session.commit()`), and short-circuit no-tx FFI calls inside `BaseSyncDriver.commit()`/`BaseAsyncDriver.commit()` guarded strictly on `getattr(self.connection, "in_transaction", None) is False` (never short-circuiting when `in_transaction` is absent)[^sqlspec-native].
- **Guarded `_execute_many_hit_executor`, `_helpers.py` & base cleanup (`driver/base.py`, `driver/_helpers.py`, `driver/__init__.py`)**: Wire `_execute_many_hit_executor` guarded by `type(self).dispatch_execute_many is BaseSyncDriver.dispatch_execute_many` (or async base) and `self.connection is not _CLOSED_CONNECTION`. Extend `BaseSyncDriver._callable_accepts_param` (or add a shared cached helper in `driver/_helpers.py`) with `allow_var_keyword: bool = False` and `on_error: bool = False` for Spanner and BigQuery in `ch05:t03`. Hoist `_data_dictionary_cls`, lazy `data_dictionary`, and `_SAVEPOINT_SQL`; delegate `_arrow_cursor_to_pyarrow` to `_coerce_arrow_payload(..., require_pyarrow=True)` WITHOUT deleting it while preserving `ensure_pyarrow()`, `to_arrow_ipc()`, `from_pylist()`, and empty-batch (`table.slice(0, 0)`) return behavior; remove the redundant `isinstance(exc, (InterfaceError, InternalError, DatabaseError))` branch in `src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver._map_native_database_exception`[^sqlspec-base]. Create `driver/_helpers.py` consolidating `map_native_database_exception`, UTC, row-shaping, identifier, table-ref, JSON, statement-config, and URL helpers for Wave 2 adapters.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Zero-replica Vertebra adapters on `SQLSpecPlugin` | `test_native_sqlspec_plugin.py` (`test_routing_off_registers_no_middleware_hooks_or_routing_provider`) | All 12 Vertebra sync/async configs (including `DataFusionSyncConfig`) yield `supports_read_routing is False`, empty `app_config.middleware`, and no `db_routing` provider |
| Warm `_stmt_cache` hit on all projection/wire/Arrow methods | `test_cache_hit.py` | `select_structs`, `select_raw_json_value`, `return_format` (`json_bytes`/`msgpack_bytes` including ADR-010 writes), `select_to_arrow`, and `stream_arrow_batches` hit `_stmt_cache` without calling `prepare_statement` |
| Closed-session & custom-hook safety | `test_cache_hit.py` | Calling projections or `execute_many` after session close (`_mark_closed()` / `_CLOSED_CONNECTION`) raises `ImproperConfigurationError`; subclass `dispatch_execute_many` override is never bypassed |
| Fused `provide_session()`, lock-free `InitializedConnections`, no-tx `commit()`, `_arrow_cursor_to_pyarrow` | `test_driver.py` | Session checkout runs fused path, `InitializedConnections.__contains__` handles recycled IDs & concurrent adds safely, no-tx `commit()` skips FFI only when `getattr(conn, "in_transaction", None) is False` (still calls `commit()` when `in_transaction` is absent), `_ActiveSessionHandle` still calls `session.commit()`, and `_arrow_cursor_to_pyarrow` preserves `ensure_pyarrow()`, `to_arrow_ipc()`, `from_pylist()`, and empty-batch behavior |
| Declarative `derive_pool`, `:memory:` default & `_callable_accepts_param` | `test_config_generics.py`, `test_driver.py` | Derived configs clone overrides without mutating the source config, `:memory:` targets preserve `ch01:t06`'s `share_pool=False` default, and `_callable_accepts_param` honors `allow_var_keyword` and `on_error` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/driver src/py/vertebra/extensions/sqlspec/native.py && \
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/driver src/py/vertebra/extensions/sqlspec/native.py && \
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncAdapterConfig`/`AsyncAdapterConfig` define no runtime pass-through replica methods, and `test_routing_off_registers_no_middleware_hooks_or_routing_provider` asserts zero middleware across Vertebra adapters.
- [ ] All projection, wire, and Arrow methods use the guarded `_stmt_cache` fast path with `_CLOSED_CONNECTION`, `_mark_closed()`, and `self.connection is self._bound_connection` safety.
- [ ] `provide_session()` fuses sync/async contexts across all 12 engines, `InitializedConnections.__contains__` is lock-free, `_ActiveSessionHandle` binds sync/async teardown once, and no-tx `commit()` short-circuits FFI strictly when `getattr(self.connection, "in_transaction", None) is False`.
- [ ] `_execute_many_hit_executor` is guarded, `SyncProjection`/`AsyncProjection._try_raw_select_hit` pass `expected_execute=driver._cache_hit_owner().execute`, `_callable_accepts_param` supports `allow_var_keyword`/`on_error`, `driver/_helpers.py` is exported, `_arrow_cursor_to_pyarrow` delegates to `_coerce_arrow_payload(..., require_pyarrow=True)` preserving `ensure_pyarrow()`/`to_arrow_ipc()`/`from_pylist()`/empty-batch semantics, and the redundant exception branch in `BaseSyncDriver._map_native_database_exception` is removed.
- [ ] Scoped `ruff`, `mypy`, and `pytest` exit 0.

[^ch-spec]: `../spec.md`
[^sqlspec-cfg]: `src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig`
[^sqlspec-base]: `src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver`
[^sqlspec-ctx]: `src/py/vertebra/extensions/sqlspec/driver/contexts.py::InitializedConnections`
[^sqlspec-proj]: `src/py/vertebra/extensions/sqlspec/driver/projection.py`
[^sqlspec-native]: `src/py/vertebra/extensions/sqlspec/native.py::_ActiveSessionHandle`
