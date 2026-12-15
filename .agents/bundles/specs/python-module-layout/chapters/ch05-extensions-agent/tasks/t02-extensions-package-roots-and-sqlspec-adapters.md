---
type: Task
id: "ch05:t02"
chapter_id: ch05-extensions-agent
title: "Finalize extensions and agent package roots, update adapter boundary test, and verify Chapter 05"
description: "Audit and finalize lazy-export tables across extensions/sqlspec and agent/, update src/py/tests/unit/extensions/test_import_boundaries.py to match vertebra.extensions.sqlspec.driver, verify dynamic test string sites, confirm zero old paths and underscore leaks, and pass Chapter 05 verification."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch05:t01"
read_set:
  - "src/py/vertebra/extensions/sqlspec/__init__.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/__init__.py:520-530"
  - "src/py/vertebra/extensions/sqlspec/adapters/__init__.py:1-20"
  - "src/py/vertebra/extensions/sqlspec/adapters/__init__.py:516-532"
  - "src/py/vertebra/extensions/sqlspec/_driver/__init__.py:1-86"
  - "src/py/vertebra/extensions/sqlspec/proxy/__init__.py:1-6"
  - "src/py/vertebra/extensions/sqlspec/provider/__init__.py:1-30"
  - "src/py/vertebra/agent/__init__.py:1-15"
  - "src/py/tests/unit/extensions/test_import_boundaries.py:43-83"
  - "src/py/tests/unit/extensions/fastapi/test_plugin.py:1005-1025"
  - "src/py/tests/unit/extensions/fastapi/test_plugin.py:1655-1670"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:1269-1292"
  - "src/py/tests/unit/extensions/sqlspec/test_driver.py:1195-1225"
  - "src/py/tests/unit/extensions/sqlspec/test_adk.py:1-25"
files:
  - src/py/vertebra/extensions/sqlspec/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/__init__.py
  - src/py/vertebra/extensions/sqlspec/driver/__init__.py
tests:
  - src/py/tests/unit/extensions/test_import_boundaries.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
estimated_loc: 70
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9db98521
sources:
  - id: ch05-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch05-extensions-agent/spec.md"
    title: "Chapter 05 specification"
  - id: sqlspec-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/__init__.py"
    title: "SQLSpec root lazy-export table"
  - id: sqlspec-adapters-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/__init__.py"
    title: "SQLSpec adapters lazy-export table"
  - id: sqlspec-driver-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/__init__.py"
    title: "SQLSpec driver package root exports"
  - id: extensions-import-boundaries
    resource: "repo:src/py/tests/unit/extensions/test_import_boundaries.py"
    title: "SQLSpec adapter isolation boundary tests"
  - id: agent-init
    resource: "repo:src/py/vertebra/agent/__init__.py"
    title: "Agent root lazy-export table importing agent.lazy"
  - id: fastapi-plugin-tests
    resource: "repo:src/py/tests/unit/extensions/fastapi/test_plugin.py"
    title: "FastAPI subprocess import tests referencing web helpers"
  - id: adapter-contract-tests
    resource: "repo:src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py"
    title: "SQLSpec adapter contract tests importing sqlspec.driver"
  - id: sqlspec-driver-tests
    resource: "repo:src/py/tests/unit/extensions/sqlspec/test_driver.py"
    title: "SQLSpec driver subprocess isolation tests"
tags:
  - python-layout
  - extensions
  - sqlspec
  - lazy-exports
completed_at: 2026-12-15T05:05:02Z
blocked_reason: null
---

# `ch05:t02` — Finalize `extensions` and `agent` package roots, update adapter boundary test, and verify Chapter 05

## Objective & Scope Boundary

Inspect and finalize lazy-export tables, `TYPE_CHECKING` imports, and internal re-exports across `extensions/sqlspec/__init__.py`[^sqlspec-init], `extensions/sqlspec/adapters/__init__.py`[^sqlspec-adapters-init], `extensions/sqlspec/driver/__init__.py`[^sqlspec-driver-init], `extensions/sqlspec/{proxy,provider,adk}/__init__.py`, `agent/__init__.py`[^agent-init], and the seven `agent/*/` subpackages (`acp`, `bridges`, `live`, `mcp`, `mcp/transports`, `providers`, `ui`) after `ch05:t01`[^ch05-spec]. Update `src/py/tests/unit/extensions/test_import_boundaries.py`[^extensions-import-boundaries] so its adapter-core check matches `vertebra.extensions.sqlspec.driver`, and verify dynamic `import_module` string literals in FastAPI and SQLSpec tests[^fastapi-plugin-tests][^adapter-contract-tests][^sqlspec-driver-tests]. Confirm zero remaining old Chapter 05 paths and zero cross-directory underscore leaks via `rewrite_layout.py --check`, and run the full Chapter 05 verification suite.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/__init__.py:1-25` and `src/py/vertebra/extensions/sqlspec/__init__.py:520-530` — `TYPE_CHECKING` imports from `sqlspec.driver` and `_EXPORT_MAP`.
- `src/py/vertebra/extensions/sqlspec/adapters/__init__.py:1-20` and `src/py/vertebra/extensions/sqlspec/adapters/__init__.py:516-532` — `_EXPLICIT_EXPORTS` mapping `AsyncAdapterConfig`, `BaseAsyncDriver`, `BaseSyncDriver`, and `SyncAdapterConfig` to `vertebra.extensions.sqlspec.driver`.
- `src/py/vertebra/extensions/sqlspec/_driver/__init__.py:1-86` — Re-exports from `driver.{base,config,contexts}` and `vertebra.extensions.sqlspec.statement`.
- `src/py/vertebra/extensions/sqlspec/proxy/__init__.py:1-6` and `src/py/vertebra/extensions/sqlspec/provider/__init__.py:1-30` — Imports from `proxy.{_sync,_async}` and `provider._common`.
- `src/py/vertebra/agent/__init__.py:1-15` — Root `from vertebra.agent.lazy import agent_lazy_exports` import.
- `src/py/tests/unit/extensions/test_import_boundaries.py:43-83` — `test_isolated_adapter_core_has_no_driver_or_sibling_imports` checking `"_driver" in mod` and `"_driver" in alias.name`.
- `src/py/tests/unit/extensions/fastapi/test_plugin.py:1005-1025`, `1655-1670`, `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:1269-1292`, `src/py/tests/unit/extensions/sqlspec/test_driver.py:1195-1225`, and `src/py/tests/unit/extensions/sqlspec/test_adk.py:1-25` — Dynamic string literals and `sqlspec.adk._common` imports.

## Contracts & Edge Cases

- **`extensions/sqlspec/adapters/__init__.py` `_EXPLICIT_EXPORTS`**: Lines 519, 523, 524, and 527 reference `"vertebra.extensions.sqlspec.driver"`, preserving lazy attribute access for `AsyncAdapterConfig`, `BaseAsyncDriver`, `BaseSyncDriver`, and `SyncAdapterConfig`.
- **`extensions/sqlspec/driver/__init__.py` internal imports**: Preserve public `__all__` and internal `_`-prefixed re-exports (`_DriverSyncRowSource`, `_AdapterSyncCursorContext`, etc.) imported by `adapters/*/driver.py` and `test_adapter_contract.py`.
- **`proxy/`, `provider/`, and `adk/`**: Confirm `proxy/streaming.py` imports from `proxy._common`, `proxy._async`, and `proxy._sync`, `provider/{_sync,_async}.py` import from `provider._common`, and adapter `adk/_common.py` modules plus `test_adk.py` import from `vertebra.extensions.sqlspec.adk._common`.
- **`src/py/tests/unit/extensions/test_import_boundaries.py`**[^extensions-import-boundaries]: Update `test_isolated_adapter_core_has_no_driver_or_sibling_imports` (lines 48, 56, 70) to forbid `vertebra.extensions.sqlspec.driver` (checking `mod == "vertebra.extensions.sqlspec.driver" or mod.startswith("vertebra.extensions.sqlspec.driver.")` and matching `alias.name`) instead of `"_driver"`. Keep `adapters/*/reconcile.py` (`down = downgrade`) untouched.
- **`agent/` lazy exports & dynamic test string sites**: Confirm `agent/__init__.py` and all seven `agent/*/` subpackage roots import `agent_lazy_exports` from `vertebra.agent.lazy`. Confirm triple-quoted subprocess snippets in `fastapi/test_plugin.py` (lines 1011, 1016, 1663) and `sqlspec/test_driver.py` (lines 1209–1210), plus `test_adapter_contract.py` (lines 1272–1275, 1285), reference `vertebra.extensions.web.*`, `vertebra.extensions.sqlspec.driver.*`, and `vertebra.extensions.sqlspec.reconcile`.
- **Stale-path, depth, and underscore-leak audit**: `rewrite_layout.py --chapter ch05-extensions-agent --check` confirms zero remaining old Chapter 05 paths, zero unaddressed `__file__`-relative depth changes, and zero cross-directory underscore imports across the entire `src/py/vertebra` tree (because `agent/mcp/_core/` stays directory-private and `extensions/sqlspec/adk/_common.py` uses the reserved name).

## Test Matrix

Verify zero remaining old Chapter 05 paths and zero cross-directory underscore leaks via `rewrite_layout.py --chapter ch05-extensions-agent --check`, clean `ruff check` and `mypy` across `src/py/vertebra` and `tools`, and green pytest runs across `src/py/tests/unit/test_import_boundaries.py`, `src/py/tests/unit/extensions`, and `src/py/tests/unit/agent`.

## Verification

```bash
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch05-extensions-agent --check
uv run --no-sync ruff check src/py tools
uv run --no-sync mypy src/py/vertebra tools
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/extensions src/py/tests/unit/agent -q --tb=short
```

## Acceptance Criteria

- `extensions/sqlspec/__init__.py`, `extensions/sqlspec/adapters/__init__.py`, `extensions/sqlspec/driver/__init__.py`, `proxy/__init__.py`, `provider/__init__.py`, `adk/__init__.py`, and `agent/__init__.py` (plus seven `agent/*/` subpackages) reference only the new Chapter 05 module paths.
- `src/py/tests/unit/extensions/test_import_boundaries.py` forbids `vertebra.extensions.sqlspec.driver` in adapter `core.py` modules.
- All dynamic `import_module` test strings in `fastapi/test_plugin.py`, `test_adapter_contract.py`, and `test_driver.py` target the new Chapter 05 module paths.
- `rewrite_layout.py --chapter ch05-extensions-agent --check`, `ruff check src/py tools`, `mypy src/py/vertebra tools`, and `pytest` over `test_import_boundaries.py`, `extensions`, and `agent` unit suites all exit `0`.
