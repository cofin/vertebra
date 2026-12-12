---
type: Task
id: sqlspec-native-plugin:t01
chapter_id: null
title: Type keys for every distinct driver and connection type
description: Register a request-scoped type provider for each driver or connection type held by exactly one DI-enabled config, keeping the default-binding rule for shared types.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/sqlspec-native-plugin/spec.md
  - src/py/vertebra/extensions/sqlspec/native.py
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
files:
  - src/py/vertebra/extensions/sqlspec/native.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
estimated_loc: 110
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: native-plugin
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
    title: "Native SQLSpecPlugin on_app_init type-key registration"
  - id: native-default-index
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_select_default_index
    title: "Default binding selection"
  - id: native-type-alias
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_type_alias
    title: "Type-keyed provider factory"
  - id: native-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py::test_plugin_protocols_and_construction_modes
    title: "Native plugin unit tests"
tags: [sqlspec, di, multi-config, tdd]
---

# t01 — Type keys for every distinct driver and connection type

## Objective & Scope Boundary

Implement R1 and R2 from the spec.
Today `on_app_init` registers a driver and connection type key only for the default binding of each sync/async kind [^native-default-index].
After this task, each type held by exactly one DI-enabled binding gets a type key for that binding.
Shared types keep today's rule.

In scope: `_type_key_owners` (signature in spec section 2) and its use in `SQLSpecPlugin.on_app_init` [^native-plugin].
Out of scope: replica and routing keys (t02), factory changes (t03), and the Litestar tests (t04).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/native.py` — `SQLSpecPlugin.on_app_init`, `_select_default_index`, `_resolve_concrete_type`, `_make_type_alias` [^native-type-alias].
- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py` — fixtures and HTTP test style in `test_async_http_di_transactions_direct_submit_and_shutdown` [^native-tests].
- Spec section 2: `_type_key_owners` signature, Edge-Case matrix rows on type keys.

## Contracts & Edge Cases

- Compute owners once per attribute (`"driver_type"`, `"connection_type"`) before the per-binding loop. Skip bindings with `disable_di=True`.
- Use `_resolve_concrete_type` to read each type, so `Any`, `object`, and non-class values never become keys.
- A type held by one binding maps to that binding's index.
- A type held by several bindings maps to the first binding, in config order, that is the default of its kind (`_select_default_index`). If none is, no key is registered.
- Register with `app_config.dependencies.setdefault(...)` through `_make_type_alias`, so user-registered providers win.
- Keep `_select_default_index` unchanged; `_type_key_owners` calls it.
- Python style: no inline `#` comments, Google docstrings, PEP 604 types.

## Test Matrix

Add tests to `test_native_sqlspec_plugin.py`. Use real configs and the public `Vertebra` + `AsyncTestClient` seams; no mocks of the plugin.

| Test | Setup | Assertion |
| --- | --- | --- |
| `test_distinct_async_driver_types_inject_by_type` | `SQLiteAsyncConfig(bind_key="primary")` and `AiosqliteConfig(bind_key="analytics")`, both on temp files | One handler takes `TypeDependency[SQLiteAsyncDriver]` and `TypeDependency[AiosqliteDriver]`, writes through both, returns 200; rows are visible afterwards through fresh sessions |
| `test_shared_driver_type_keys_default_binding_only` | Two `SQLiteAsyncConfig` bindings, `bind_key="default"` and `bind_key="analytics"` | `TypeDependency[SQLiteAsyncDriver]` resolves the default binding's database; `NamedDependency` `analytics_session` resolves the other |
| Extend an existing sync/async multi-config test or add one | `SQLiteSyncConfig` and `SQLiteAsyncConfig` | Both driver types still inject by type, so today's behaviour holds |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/native.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] An app with async SQLite and async aiosqlite configs injects both drivers by type.
- [ ] Shared driver types register once, for the default binding.
- [ ] Existing native plugin tests pass unchanged.
- [ ] No new per-request work: type ownership is computed in `on_app_init` only.

[^native-plugin]: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
[^native-default-index]: repo:src/py/vertebra/extensions/sqlspec/native.py::_select_default_index
[^native-type-alias]: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_type_alias
[^native-tests]: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py::test_plugin_protocols_and_construction_modes
