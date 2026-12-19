---
type: Task
id: "ch05:t07"
chapter_id: ch05-sqlspec-and-python-db
title: "Optimize SQLSpec leases, statement cache, reconcile, storage, CLI sys.path, and Stream 8 cleanup"
description: "Optimize leases.py, remove outer RLock in statement.py, fix reconcile.py nested ctx_ext drop, switch storage.py is_path_sync/delete_sync/delete_async to O(1) list_page, fix cli/sqlspec.py sys.path leak, apply grouped lazy exports across 14 __init__.py files, and conditionally remove local untracked __pycache__-only dirs (net -570 to -800 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/extensions/sqlspec/leases.py
  - src/py/vertebra/extensions/sqlspec/statement.py
  - src/py/vertebra/extensions/sqlspec/reconcile.py
  - src/py/vertebra/extensions/sqlspec/storage.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/vertebra/extensions/sqlspec/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/__init__.py
  - src/py/vertebra/cli/sqlspec.py
files:
  - src/py/vertebra/extensions/sqlspec/leases.py
  - src/py/vertebra/extensions/sqlspec/statement.py
  - src/py/vertebra/extensions/sqlspec/reconcile.py
  - src/py/vertebra/extensions/sqlspec/storage.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/vertebra/extensions/sqlspec/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/__init__.py
  - src/py/vertebra/cli/sqlspec.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_reconcile.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
  - src/py/tests/unit/extensions/sqlspec/test_leases_and_statement.py
estimated_loc: 750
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
    title: "Chapter 05 specification and Stream 8 contracts"
  - id: sqlspec-audit
    resource: ../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec leases, statement, reconcile, storage, CLI, and Stream 8 audit"
  - id: sqlspec-leases
    resource: repo:src/py/vertebra/extensions/sqlspec/leases.py
    title: "Broker lease helpers using @runtime_checkable and iscoroutinefunction"
  - id: sqlspec-stmt
    resource: repo:src/py/vertebra/extensions/sqlspec/statement.py
    title: "Statement config cache wrapped in outer RLock"
  - id: sqlspec-reconcile
    resource: repo:src/py/vertebra/extensions/sqlspec/reconcile.py
    title: "Migration reconcile resolver dropping nested ctx_ext overrides"
  - id: sqlspec-storage
    resource: repo:src/py/vertebra/extensions/sqlspec/storage.py
    title: "Storage bridge using recursive list_objects in is_path and delete"
  - id: cli-sqlspec
    resource: repo:src/py/vertebra/cli/sqlspec.py::_resolve_config_paths
    title: "CLI sys.path insertion leak when user config prepends to sys.path"
tags:
  - performance
  - debloat
  - sqlspec
  - leases
  - storage
  - cli
---

# Optimize SQLSpec Leases, Statement Cache, and Storage

## Objective & Scope Boundary

Fix five targeted performance/correctness defects across SQLSpec utilities and `cli/sqlspec.py`, execute Stream 8 (`-570` to `-800` LOC via grouped `lazy_exports_from_submodules`, `storage.py` pure helpers, `Proxy*Config` mixin in `plugin.py`, and `leases.py`/`reconcile.py` cleanup), create the new test module `src/py/tests/unit/extensions/sqlspec/test_leases_and_statement.py`, and conditionally clean up any of the 10 local untracked `__pycache__`-only directories present in the working tree[^ch-spec][^sqlspec-audit].

Changes stay strictly inside the 20 listed files (plus the new `test_leases_and_statement.py` test module). Do not modify `driver/`, `adapters/*/{config,core,driver,_typing,data_dictionary,litestar,events}.py`, `proxy/`, `provider/`, `native.py`, or `cli/plugin_registry.py`.

## Bounded Read Manifest

- `../spec.md` — Requirements R5.7 and Stream 8 bounds[^ch-spec].
- `src/py/vertebra/extensions/sqlspec/leases.py` — Inspect `acquire_lease_async`, `quarantine_lease_async`, `release_lease`, `release_lease_async`, `_is_lease_quarantined`, and the 4 `@runtime_checkable` Protocols (`_HasSlotGeneration`, `_QuarantinableLease`, `_SyncTeardownLease`, `_ReleasableLease`)[^sqlspec-leases].
- `src/py/vertebra/extensions/sqlspec/statement.py` — Inspect `_STATEMENT_CONFIG_LOCK` and `build_cached_statement_config` around `@lru_cache`[^sqlspec-stmt].
- `src/py/vertebra/extensions/sqlspec/reconcile.py` — Inspect `_resolve_extension_targets`[^sqlspec-reconcile].
- `src/py/vertebra/extensions/sqlspec/storage.py` — Inspect `delete_sync`, `delete_async`, and `is_path_sync`[^sqlspec-storage].
- `src/py/vertebra/extensions/sqlspec/plugin.py` & 14 `__init__.py` files — Inspect `Proxy*Config` duplication and `_EXPORT_MAP` tables.
- `src/py/vertebra/cli/sqlspec.py` — Inspect `_resolve_config_paths`[^cli-sqlspec].

## Contracts & Edge Cases

- **`leases.py` fast dispatch & `release_sync` fix**: Check `isinstance(broker, SyncBrokerTransport)` BEFORE `_is_async_callable(broker.acquire)` / `broker.quarantine` (skipping `inspect.iscoroutinefunction` + `isinstance(..., Awaitable)` per call)[^sqlspec-leases]. Short-circuit `if lease is None: return False` in `_is_lease_quarantined`. Remove `@runtime_checkable` from the 4 internal Protocols (`_HasSlotGeneration`, `_QuarantinableLease`, `_SyncTeardownLease`, `_ReleasableLease`) and use direct `getattr` checks. In `src/py/vertebra/extensions/sqlspec/leases.py::release_lease_async`, add handling for leases exposing `release_sync()` (dispatching via `SyncPool.default().submit_async(release_sync)` before falling back to generic `release()` or broker transport).
- **`statement.py` lock-free 3.14t cache**: Remove the outer `_STATEMENT_CONFIG_LOCK` around `_profile_template` and `_native_template` `@lru_cache` lookups (CPython 3.12+/3.14t/3.15t `@lru_cache` is internally thread-safe), eliminating global free-threaded lock contention[^sqlspec-stmt].
- **`src/py/vertebra/extensions/sqlspec/reconcile.py::_resolve_extension_targets` nested `ctx_ext` bug**: When `runner_ext in _KNOWN_EXTENSIONS`, merge `ctx_ext[runner_ext]` (if present and a `Mapping`, raising `MigrationError` if non-mapping) into `merged` instead of dropping nested overrides such as `{"litestar": {"manage_schema": False}}`[^sqlspec-reconcile].
- **`storage.py` O(1) prefix check**: Replace recursive `list_objects_sync` and full `list(qualified)` scans in `src/py/vertebra/extensions/sqlspec/storage.py::is_path_sync`, `delete_sync`, and `delete_async` with O(1) `list_page(..., limit=1)` (falling back cleanly only if a mock store omits `list_page`)[^sqlspec-storage]. Factor shared pure helpers between sync and async methods.
- **Stream 8 (`plugin.py`, 14 `__init__.py`, conditional local `__pycache__` cleanup) & `cli/sqlspec.py`**: Factor `Proxy*Config` mixin in `plugin.py`. Replace 652-LOC `_EXPORT_MAP` tables across `sqlspec/__init__.py`, `adapters/__init__.py`, and 12 `adapters/*/__init__.py` with grouped `lazy_exports_from_submodules` preserving every `TYPE_CHECKING` import and `__all__` export. In `src/py/vertebra/cli/sqlspec.py::_resolve_config_paths`, remove `cwd` from `sys.path` in `finally` whenever `cwd_added` and `cwd in sys.path` (do NOT require `sys.path[0] == cwd` because imported user configs may prepend paths)[^cli-sqlspec]. Conditionally delete any of the 10 local untracked `__pycache__`-only dirs (`_adk/`, `_driver/`, 8 `adapters/*/adk/`) only if present in the working tree (no-op on clean checkouts).

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| `leases.py` sync/async dispatch, `None` quarantine & `release_sync` | `test_leases_and_statement.py` (new test module to create) | `SyncBrokerTransport` avoids `iscoroutinefunction`; `_is_lease_quarantined(None)` is `False`; `release_lease_async` invokes `release_sync()` on sync-teardown custom leases |
| `statement.py` concurrent builds without outer `RLock` | `test_leases_and_statement.py` (new test module to create) | Multi-threaded `build_cached_statement_config` and `native_statement_config` return isolated configs cleanly |
| `reconcile.py` nested `ctx_ext[runner_ext]` override | `test_reconcile.py` | Passing `context.extension_config={"litestar": {"manage_schema": False}}` under `litestar` runner merges the override and respects `manage_schema=False` / `migration_mode` |
| `storage.py` O(1) `list_page` in `is_path_sync` and non-recursive `delete_sync`/`delete_async` | `test_storage.py` | Calls `list_page(..., limit=1)` rather than full recursive `list` and raises `IsADirectoryError` on non-empty prefix |
| `cli/sqlspec.py` `sys.path` restoration & grouped lazy exports | `test_leases_and_statement.py` (new test module to create) | User config prepending to `sys.path` still removes inserted `cwd`; every `__all__` symbol across all 14 `__init__.py` files resolves identically |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/leases.py src/py/vertebra/extensions/sqlspec/statement.py src/py/vertebra/extensions/sqlspec/reconcile.py src/py/vertebra/extensions/sqlspec/storage.py src/py/vertebra/extensions/sqlspec/plugin.py src/py/vertebra/extensions/sqlspec/__init__.py src/py/vertebra/extensions/sqlspec/adapters/__init__.py src/py/vertebra/extensions/sqlspec/adapters/*/__init__.py src/py/vertebra/cli/sqlspec.py && \
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/leases.py src/py/vertebra/extensions/sqlspec/statement.py src/py/vertebra/extensions/sqlspec/reconcile.py src/py/vertebra/extensions/sqlspec/storage.py src/py/vertebra/extensions/sqlspec/plugin.py src/py/vertebra/cli/sqlspec.py && \
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_reconcile.py src/py/tests/unit/extensions/sqlspec/test_storage.py src/py/tests/unit/extensions/sqlspec/test_leases_and_statement.py -q --tb=short
```

## Acceptance Criteria

- [ ] `leases.py` drops all 4 `@runtime_checkable` Protocols, checks `SyncBrokerTransport` before `_is_async_callable`, short-circuits `None` in `_is_lease_quarantined`, and handles `release_sync()` in `release_lease_async`.
- [ ] `statement.py` removes `_STATEMENT_CONFIG_LOCK` from cache hit paths.
- [ ] `reconcile.py` merges nested `ctx_ext[runner_ext]` overrides, `storage.py` uses O(1) `list_page(..., limit=1)`, and `cli/sqlspec.py` never leaks `cwd` in `sys.path`.
- [ ] All 14 `__init__.py` files use grouped `lazy_exports_from_submodules`, `plugin.py` consolidates `Proxy*Config`, any local untracked `__pycache__`-only directories are removed if present, and new test module `test_leases_and_statement.py` is created.
- [ ] Scoped `ruff`, `mypy`, and `pytest` exit 0.

[^ch-spec]: `../spec.md`
[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^sqlspec-leases]: `src/py/vertebra/extensions/sqlspec/leases.py`
[^sqlspec-stmt]: `src/py/vertebra/extensions/sqlspec/statement.py`
[^sqlspec-reconcile]: `src/py/vertebra/extensions/sqlspec/reconcile.py`
[^sqlspec-storage]: `src/py/vertebra/extensions/sqlspec/storage.py`
[^cli-sqlspec]: `src/py/vertebra/cli/sqlspec.py::_resolve_config_paths`
