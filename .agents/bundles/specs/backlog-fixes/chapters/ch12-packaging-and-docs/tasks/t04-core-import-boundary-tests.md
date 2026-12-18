---
type: Task
id: "ch12:t04"
chapter_id: ch12-packaging-and-docs
title: "Add AST and subprocess core-wheel import boundary tests (#552)"
description: "Extend test_import_boundaries.py to assert zero framework/server/CLI/agent/build/testing imports across all core-shipped modules and verify core data extensions in isolated subprocesses."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch12:t01"
  - "ch12:t02"
read_set:
  - "src/py/tests/unit/test_import_boundaries.py:50-80"
  - "src/py/tests/unit/test_import_boundaries.py:164-253"
  - "src/py/vertebra/extensions/__init__.py:1-1"
  - "src/py/vertebra/extensions/storage_common.py:1-40"
files: []
tests:
  - src/py/tests/unit/test_import_boundaries.py
estimated_loc: 110
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: import-boundaries
    resource: "repo:src/py/tests/unit/test_import_boundaries.py::test_top_level_packages_do_not_import_upward"
    title: "Static AST and subprocess import boundary test suite"
  - id: core-pyproject
    resource: "repo:pyproject.toml"
    title: "vertebra-core package wheel exclusion boundaries"
tags:
  - testing
  - import-boundaries
  - packaging
  - issue-552
---

## Objective & Scope Boundary

Extend `src/py/tests/unit/test_import_boundaries.py` to enforce the `#552` core-wheel import boundaries permanently via AST analysis and isolated subprocess checks.

Scope boundaries:
- Edit only `src/py/tests/unit/test_import_boundaries.py`.
- Keep all existing tests (`test_framework_extension_imports_isolated_from_siblings_and_alchemy`, `test_top_level_packages_do_not_import_upward`, `test_broker_extension_imports_clear_of_framework_and_server`, etc.) passing.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/tests/unit/test_import_boundaries.py:50-80`, `164-253` — `_PACKAGE_LAYER_RANK`, `test_top_level_packages_do_not_import_upward`, `test_postgres_driver_imports_clear_of_framework_server_and_cli_deps`, `test_broker_extension_imports_clear_of_framework_and_server`[^import-boundaries]
- `src/py/vertebra/extensions/__init__.py:1-1` and `src/py/vertebra/extensions/storage_common.py:1-40` — core extension root and shared storage helper[^core-pyproject]

## Contracts & Edge Cases

1. **Core-shipped extension file set helper**:
   - Define `_SERVER_ONLY_EXTENSION_SUBPACKAGES = frozenset({"apex", "django", "fastapi", "flask", "grpc", "litestar", "starlette", "web"})` and `_SERVER_ONLY_EXTENSION_MODULES = frozenset({"alchemy/native.py", "alchemy/providers.py", "alchemy/exceptions.py", "sqlspec/native.py", "sqlspec/store.py", "sqlalchemy/store.py", "broker/plugin.py"})`.
   - Define `_CORE_FORBIDDEN_TARGET_PREFIXES = ("vertebra.framework", "vertebra.server", "vertebra.cli", "vertebra.supervisor", "vertebra.agent", "vertebra.build", "vertebra.testing")`.
2. **AST boundary test (`test_core_shipped_extensions_do_not_import_server_layers`)**:
   - Parse every `.py` file under `src/py/vertebra/extensions/` not in the server-only subpackages/modules, skipping `if TYPE_CHECKING:` blocks (`_iter_runtime_imported_targets` or AST walk ignoring `if TYPE_CHECKING:`), and assert zero runtime imports targeting `_CORE_FORBIDDEN_TARGET_PREFIXES` or any server-only `vertebra.extensions.*` path.
3. **Subprocess isolation tests (`@pytest.mark.parametrize`)**:
   - Block all `_CORE_FORBIDDEN_TARGET_PREFIXES` plus `vertebra.extensions.broker.plugin`, `vertebra.extensions.sqlalchemy.store`, `vertebra.extensions.sqlspec.native`, `vertebra.extensions.sqlspec.store`, and `vertebra.extensions.alchemy.{native,providers,exceptions}` via `sys.modules[mod] = None` in a fresh Python subprocess.
   - Verify:
     - `sqlalchemy.create_engine("postgresql+vertebra://user:pass@localhost/db")` (or `sqlalchemy.dialects.registry.load("postgresql.vertebra")`) resolves `SyncPostgreSQLDialect` without loading any blocked module.
     - Importing `vertebra.extensions.sqlspec.adapters.postgres` (`PostgresSyncConfig`, `PostgresAsyncConfig`), `vertebra.extensions.sqlspec.adapters.sqlite` (`SQLiteSyncConfig`), and `vertebra.extensions.sqlspec.plugin` (`ProxyAsyncConfig`) succeeds without loading any blocked module.
     - Importing `vertebra.extensions.alchemy` (`SyncAlchemyConfig`, `SyncSessionBroker`) and `vertebra.extensions.broker` (`SyncBrokerTransport`, `AsyncBrokerTransport`) succeeds without loading `vertebra.framework` or `BrokerPlugin`.

## Test Matrix

- AST scan of every core-shipped file in `extensions/` passes with zero runtime imports of `framework`/`server`/`cli`/`supervisor`/`agent`/`build`/`testing` or server extensions.
- Parametrized subprocess imports (`sqlalchemy` `postgresql+vertebra://`, `sqlspec` adapter configs + proxy config, `alchemy` config + broker, `broker` core) pass with server/framework modules poisoned to `None`.

## Verification

- `uv run --no-sync ruff check src/py/tests/unit/test_import_boundaries.py`
- `uv run --no-sync mypy src/py/tests/unit/test_import_boundaries.py`
- `uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short`

## Acceptance Criteria

- `test_import_boundaries.py` enforces `#552` static AST and runtime subprocess isolation boundaries across all core-shipped data extensions.
- All existing and new tests in `test_import_boundaries.py` pass with zero inline `#` comments.
