---
type: Task
id: "ch02-auth-security-sqlspec:t09"
chapter_id: ch02-auth-security-sqlspec
title: "Native SQLSpecPlugin exports and create_sqlspec_plugin framework switch"
description: "Export native SQLSpecPlugin from vertebra.extensions.sqlspec without Litestar and add framework='vertebra'|'litestar' to create_sqlspec_plugin (#307)."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch02-auth-security-sqlspec:t07"
read_set:
  - "src/py/vertebra/extensions/sqlspec/plugin.py:34-62"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:575-622"
  - "src/py/vertebra/extensions/sqlspec/__init__.py:235-250"
  - "src/py/vertebra/extensions/sqlspec/__init__.py:510-532"
  - "src/py/tests/unit/extensions/sqlspec/test_driver.py:1225-1252"
  - "src/py/tests/unit/extensions/sqlspec/test_config_generics.py:75-150"
files:
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/vertebra/extensions/sqlspec/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_config_generics.py
estimated_loc: 115
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-sqlspec-plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec plugin factory and lazy SQLSpecPlugin export"
  - id: src-sqlspec-init
    resource: src/py/vertebra/extensions/sqlspec/__init__.py
    title: "SQLSpec extension root lazy exports"
  - id: src-test-driver
    resource: src/py/tests/unit/extensions/sqlspec/test_driver.py
    title: "SQLSpec driver and optional-dependency isolation tests"
  - id: src-test-generics
    resource: src/py/tests/unit/extensions/sqlspec/test_config_generics.py
    title: "SQLSpec config generics and Litestar DI tests"
tags:
  - sqlspec
  - plugins
  - exports
completed_at: 2026-12-09T21:22:58Z
blocked_reason: null
---

# Task t09 — Native SQLSpecPlugin exports and create_sqlspec_plugin framework switch

## Objective & Scope Boundary

Wire native `SQLSpecPlugin` as the canonical `vertebra.extensions.sqlspec.SQLSpecPlugin` and `vertebra.extensions.sqlspec.plugin.SQLSpecPlugin` export with zero `litestar` dependency, and add `framework: Literal["vertebra", "litestar"] = "litestar"` with typed `@overload`s to `create_sqlspec_plugin` (`#307`, `REQ-04`). Update existing optional-dependency and Litestar integration tests in `test_driver.py` [^src-test-driver] and `test_config_generics.py` [^src-test-generics].

Out of scope: editing `native.py` (`t07`), `cli.py` (`t08`), or docs (`t10`). Keep zero inline `#` comments and zero compatibility aliases.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/plugin.py:34-62`, `575-622` — `TYPE_CHECKING`, `create_sqlspec_plugin`, `_load_litestar_sqlspec_plugin`, and `__getattr__` [^src-sqlspec-plugin].
- `src/py/vertebra/extensions/sqlspec/__init__.py:235-250`, `510-532` — `TYPE_CHECKING` and `_ROOT_EXPORT_MAP["SQLSpecPlugin"]` [^src-sqlspec-init].
- `src/py/tests/unit/extensions/sqlspec/test_driver.py:1225-1252` — subprocess `MissingDependencyError` probes with `litestar` blocked.
- `src/py/tests/unit/extensions/sqlspec/test_config_generics.py:75-150` — `create_sqlspec_plugin` and `SQLSpecPlugin` instance check.

## Symbol & Signature Contracts

### `src/py/vertebra/extensions/sqlspec/plugin.py`

1. In `TYPE_CHECKING`:
   ```python
   from sqlspec.extensions.litestar import SQLSpecPlugin as LitestarSQLSpecPlugin

   from vertebra.extensions.sqlspec.native import SQLSpecPlugin
   ```
2. Add typed `@overload`s (without docstrings per Ruff `D418`) and implementation for `create_sqlspec_plugin`:
   ```python
   @overload
   def create_sqlspec_plugin(
       *configs: Any,
       config: Any = None,
       framework: Literal["vertebra"],
       store: SyncObjectStore | AsyncObjectStore | None = None,
       storage_alias: str = "vertebra",
       storage_base_path: str = "",
       loader: Any = None,
       observability_config: Any = None,
       **kwargs: Any,
   ) -> SQLSpecPlugin: ...

   @overload
   def create_sqlspec_plugin(
       *configs: Any,
       config: Any = None,
       framework: Literal["litestar"] = "litestar",
       store: SyncObjectStore | AsyncObjectStore | None = None,
       storage_alias: str = "vertebra",
       storage_base_path: str = "",
       loader: Any = None,
       observability_config: Any = None,
       **kwargs: Any,
   ) -> LitestarSQLSpecPlugin: ...

   @overload
   def create_sqlspec_plugin(
       *configs: Any,
       config: Any = None,
       framework: Literal["vertebra", "litestar"] = "litestar",
       store: SyncObjectStore | AsyncObjectStore | None = None,
       storage_alias: str = "vertebra",
       storage_base_path: str = "",
       loader: Any = None,
       observability_config: Any = None,
       **kwargs: Any,
   ) -> SQLSpecPlugin | LitestarSQLSpecPlugin: ...
   ```
   - Validate `framework in ("vertebra", "litestar")` at the boundary, raising `ValueError(f"Unsupported framework host: {framework!r}. Expected 'vertebra' or 'litestar'")` otherwise.
   - Register storage alias when `store is not None`.
   - Build `sqlspec_instance` and add all passed configs.
   - When `framework == "vertebra"`: lazily import `SQLSpecPlugin` via `ensure_module("vertebra.extensions.sqlspec.native").SQLSpecPlugin` and return `plugin_cls(sqlspec_instance, loader=loader, observability_config=observability_config)`.
   - When `framework == "litestar"`: keep `_load_litestar_sqlspec_plugin()(sqlspec_instance, loader=loader)` unchanged.
3. Update `__getattr__(name: str) -> Any`:
   - When `name == "SQLSpecPlugin"`, return `ensure_module("vertebra.extensions.sqlspec.native").SQLSpecPlugin` (never importing `litestar`).

### `src/py/vertebra/extensions/sqlspec/__init__.py`

- In `TYPE_CHECKING`: import `SQLSpecPlugin` from `vertebra.extensions.sqlspec.native` instead of `vertebra.extensions.sqlspec.plugin`.
- In `_ROOT_EXPORT_MAP`: set `"SQLSpecPlugin": "vertebra.extensions.sqlspec.native"`.

## Edge Cases & Error Semantics

- **Zero `litestar` import for native exports**: `from vertebra.extensions.sqlspec import SQLSpecPlugin` and `create_sqlspec_plugin(cfg, framework="vertebra")` must succeed when `sys.modules["litestar"] = None`.
- **Litestar backward compatibility**: `create_sqlspec_plugin(cfg)` (default `framework="litestar"`) and `create_sqlspec_plugin(cfg, framework="litestar")` still return `sqlspec.extensions.litestar.SQLSpecPlugin` and still raise `MissingDependencyError("litestar")` when `litestar` is missing.
- **Invalid `framework` value**: Passing `framework="flask"` raises `ValueError` before attempting any optional imports.
- **Empty config with `framework="vertebra"`**: Raises `ImproperConfigurationError` via `SQLSpecPlugin.__init__`.

## Public-Seam Test Blueprint

1. In `src/py/tests/unit/extensions/sqlspec/test_driver.py` [^src-test-driver] (subprocess block at lines `1230-1248`):
   - Assert `sqlspec_ext.SQLSpecPlugin is plugin_mod.SQLSpecPlugin` and `isinstance(plugin_mod.create_sqlspec_plugin(SQLiteSyncConfig(path=":memory:", share_pool=False), framework="vertebra"), sqlspec_ext.SQLSpecPlugin)` succeed when `litestar` is blocked.
   - Keep the `MissingDependencyError("litestar")` probe for `plugin_mod.create_sqlspec_plugin()` and `plugin_mod.create_sqlspec_plugin(framework="litestar")`.
2. In `src/py/tests/unit/extensions/sqlspec/test_config_generics.py` [^src-test-generics]:
   - Update lines `139-140` to assert `isinstance(spec_plugin, LitestarSQLSpecPlugin)` (imported from `sqlspec.extensions.litestar`) for default `framework="litestar"`, and assert `isinstance(create_sqlspec_plugin(proxy_sync, proxy_async, framework="vertebra"), SQLSpecPlugin)` for native Vertebra wiring.
   - Verify `create_sqlspec_plugin(proxy_sync, framework="invalid")` raises `ValueError`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py src/py/tests/unit/extensions/alchemy/test_exports.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/plugin.py src/py/vertebra/extensions/sqlspec/__init__.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/plugin.py src/py/vertebra/extensions/sqlspec/__init__.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec/plugin.py src/py/vertebra/extensions/sqlspec/__init__.py
```

## Acceptance Criteria

- [x] `vertebra.extensions.sqlspec.SQLSpecPlugin` and `vertebra.extensions.sqlspec.plugin.SQLSpecPlugin` both resolve to native `SQLSpecPlugin` without importing `litestar`.
- [x] `create_sqlspec_plugin` supports `framework="vertebra"` (returning native `SQLSpecPlugin`) and `framework="litestar"` (default, returning Litestar's `SQLSpecPlugin`), rejecting unsupported values with `ValueError`.
- [x] Subprocess isolation test in `test_driver.py` and generic/Litestar tests in `test_config_generics.py` pass with zero warnings.
- [x] All verification commands pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- Remember Ruff `D418` forbids docstrings on `@overload` stubs in `.py` files; place the docstring on the implementation function only.
- Cross-chapter write coordination: `ch02-auth-security-sqlspec` runs in Step 2 before `ch05-dead-code-deslop-and-hygiene` (Step 3), so edits to `src/py/vertebra/extensions/sqlspec/plugin.py` and `src/py/tests/unit/extensions/sqlspec/test_driver.py` finish before `ch05:t07` runs.
- Verified with `ruff check`, `ruff format --check`, `mypy`, `pyright`, `tools/scripts/check_extras.py`, and targeted `pytest` (`458 passed` across `test_driver.py`, `test_config_generics.py`, and `test_exports.py`; `229 passed` with `-W error` across `test_config_generics.py` and `test_native_sqlspec_plugin.py`; `1 passed` with `-W error` for `test_sqlspec_core_and_events_do_not_require_adk_or_litestar`). Skipped full-repo auto-fixing `make lint` to avoid mutating files outside owned paths.

[^src-sqlspec-plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec plugin factory and lazy SQLSpecPlugin export.
[^src-sqlspec-init]: `src/py/vertebra/extensions/sqlspec/__init__.py` — SQLSpec extension root lazy exports.
[^src-test-driver]: `src/py/tests/unit/extensions/sqlspec/test_driver.py` — SQLSpec driver and optional-dependency isolation tests.
[^src-test-generics]: `src/py/tests/unit/extensions/sqlspec/test_config_generics.py` — SQLSpec config generics and Litestar DI tests.
