---
type: Task
id: "ch12:t01"
chapter_id: ch12-packaging-and-docs
title: "Make BrokerPlugin lazy in alchemy/broker and sqlspec/plugin (#552)"
description: "Move top-level BrokerPlugin imports in extensions/alchemy/broker.py and extensions/sqlspec/plugin.py behind TYPE_CHECKING and __getattr__ so core-only installs never import vertebra.framework."
worksheet_format: full
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/alchemy/broker.py:1-50"
  - "src/py/vertebra/extensions/alchemy/broker.py:580-605"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:1-56"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:682-702"
  - "src/py/vertebra/extensions/broker/__init__.py:38-81"
  - "src/py/tests/unit/extensions/alchemy/test_exports.py:724-765"
  - "src/py/tests/unit/extensions/sqlspec/test_proxy.py:45-70"
files:
  - src/py/vertebra/extensions/alchemy/broker.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
tests:
  - src/py/tests/unit/extensions/alchemy/test_exports.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
estimated_loc: 85
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: alchemy-broker
    resource: "repo:src/py/vertebra/extensions/alchemy/broker.py"
    title: "SQLAlchemy session broker and BrokerPlugin re-export"
  - id: sqlspec-plugin
    resource: "repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig"
    title: "SQLSpec proxy config module and BrokerPlugin re-export"
  - id: broker-init
    resource: "repo:src/py/vertebra/extensions/broker/__init__.py"
    title: "Broker package facade with lazy BrokerPlugin resolution"
  - id: alchemy-export-tests
    resource: "repo:src/py/tests/unit/extensions/alchemy/test_exports.py"
    title: "Alchemy exports and isolated broker import unit tests"
  - id: sqlspec-proxy-tests
    resource: "repo:src/py/tests/unit/extensions/sqlspec/test_proxy.py"
    title: "SQLSpec SHM proxy unit tests"
tags:
  - packaging
  - broker
  - sqlspec
  - alchemy
  - issue-552
---

## Objective & Scope Boundary

Resolve the eager `vertebra.framework` import chain blocking issue `#552`. Both `src/py/vertebra/extensions/alchemy/broker.py` and `src/py/vertebra/extensions/sqlspec/plugin.py` are framework-free data modules that ship in `vertebra-core`, yet both currently import `BrokerPlugin` at module import time from `vertebra.extensions.broker`. Because `vertebra.extensions.broker.plugin` lives in `vertebra-server` and imports `vertebra.framework`, eager `BrokerPlugin` imports break core-only installs.

Scope boundaries:
- Do not modify `src/py/vertebra/extensions/broker/plugin.py` or remove `BrokerPlugin` from `__all__` in `alchemy/broker.py` or `sqlspec/plugin.py`.
- Do not modify `pyproject.toml`, `src/rs/vertebra-http/pyproject.toml`, or `test_import_boundaries.py` (owned by `ch12:t02` and `ch12:t04`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/extensions/alchemy/broker.py:1-50`, `580-605` — top-level `BrokerPlugin` import and `__all__`[^alchemy-broker]
- `src/py/vertebra/extensions/sqlspec/plugin.py:1-56`, `682-702` — top-level `BrokerPlugin` import and existing `__getattr__`[^sqlspec-plugin]
- `src/py/vertebra/extensions/broker/__init__.py:38-81` — `lazy_exports` pattern for `BrokerPlugin`[^broker-init]
- `src/py/tests/unit/extensions/alchemy/test_exports.py:724-765` — `test_alchemy_broker_import_isolated_from_cache_and_orm`[^alchemy-export-tests]
- `src/py/tests/unit/extensions/sqlspec/test_proxy.py:45-70` — proxy imports and setup[^sqlspec-proxy-tests]

## Symbol & Signature Contracts

1. **`src/py/vertebra/extensions/alchemy/broker.py`**:
   - Remove `BrokerPlugin` from the top-level `from vertebra.extensions.broker import (...)` block and place `from vertebra.extensions.broker.plugin import BrokerPlugin` inside `if TYPE_CHECKING:`.
   - Keep `"BrokerPlugin"` in `__all__`.
   - Define `__getattr__, __dir__ = lazy_exports(__name__, __all__, {"BrokerPlugin": ("vertebra.extensions.broker.plugin", "BrokerPlugin")})` using `vertebra.utils.module_loader.lazy_exports`.
2. **`src/py/vertebra/extensions/sqlspec/plugin.py`**:
   - Remove `BrokerPlugin` from the top-level `from vertebra.extensions.broker import (...)` block and place `from vertebra.extensions.broker.plugin import BrokerPlugin` inside `if TYPE_CHECKING:`.
   - Keep `"BrokerPlugin"` in `__all__`.
   - Update `__getattr__(name: str) -> Any` to resolve `name == "BrokerPlugin"` lazily via `ensure_module("vertebra.extensions.broker.plugin").BrokerPlugin` (alongside `name == "SQLSpecPlugin"`).

## Edge Cases & Error Semantics

- **Core-only install behavior**: Importing `vertebra.extensions.alchemy.broker` or `vertebra.extensions.sqlspec.plugin` when `vertebra.extensions.broker.plugin` and `vertebra.framework` are absent (or blocked via `sys.modules[...] = None`) must succeed without loading `vertebra.framework` or `vertebra.server`.
- **Full/server install parity**: Accessing `alchemy.broker.BrokerPlugin`, `alchemy.BrokerPlugin`, `sqlspec.plugin.BrokerPlugin`, or `sqlspec.BrokerPlugin` when `vertebra-server` is installed must return the identical `vertebra.extensions.broker.plugin.BrokerPlugin` class.
- **Missing server plugin error**: Accessing `.BrokerPlugin` when `vertebra.extensions.broker.plugin` is absent must raise `ImportError` / `ModuleNotFoundError` (or `MissingDependencyError`) without corrupting prior module state.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/alchemy/test_exports.py`**:
  - Add a subprocess test blocking `vertebra.framework`, `vertebra.server`, and `vertebra.extensions.broker.plugin` (`sys.modules[...] = None`) and importing `vertebra.extensions.alchemy.broker` and `SyncSessionBroker` cleanly, then verifying `alchemy.broker.BrokerPlugin` still resolves to `broker.plugin.BrokerPlugin` in an unblocked environment.
- **`src/py/tests/unit/extensions/sqlspec/test_proxy.py`**:
  - Add a subprocess test blocking `vertebra.framework`, `vertebra.server`, and `vertebra.extensions.broker.plugin` and importing `vertebra.extensions.sqlspec.plugin` (`ProxyAsyncConfig`, `ProxySyncConfig`), confirming `vertebra.framework` is not in `sys.modules` and `sqlspec.plugin.BrokerPlugin` still resolves lazily when unblocked.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/alchemy/broker.py src/py/vertebra/extensions/sqlspec/plugin.py src/py/tests/unit/extensions/alchemy/test_exports.py src/py/tests/unit/extensions/sqlspec/test_proxy.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/alchemy/broker.py src/py/vertebra/extensions/sqlspec/plugin.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_exports.py src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short`

## Acceptance Criteria

- Neither `vertebra.extensions.alchemy.broker` nor `vertebra.extensions.sqlspec.plugin` imports `vertebra.extensions.broker.plugin` or `vertebra.framework` on module import.
- `BrokerPlugin` remains exported in `__all__` and resolves identically when `vertebra-server` is available.
- Ruff, Mypy, and targeted pytest suites pass with zero inline `#` comments.

## Notes & Discoveries

- `src/py/vertebra/extensions/broker/__init__.py` already uses `lazy_exports` for `BrokerPlugin`, so fixing these two re-export sites completes the lazy boundary across all four core data extension packages.
