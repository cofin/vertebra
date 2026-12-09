---
type: Task
id: "ch01-naming-sweep:t17"
chapter_id: ch01-naming-sweep
title: "Rename Alchemy session brokers, configs, SchemaServiceMixin, and APEX ORDS/MCP classes"
description: "Rename SyncSHMSessionBroker, AsyncSHMSessionBroker, _BaseSHMSessionBroker, AlchemyAsyncConfig, AlchemySyncConfig, ZeroCopyServiceMixin, and all 4 Oracle APEX ORDS/MCP classes with zero aliases."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t14"
  - "ch01-naming-sweep:t16"
read_set:
  - "src/py/vertebra/extensions/alchemy/__init__.py:1-155"
  - "src/py/vertebra/extensions/alchemy/config.py:30-165"
  - "src/py/vertebra/extensions/alchemy/plugin.py:80-135"
  - "src/py/vertebra/extensions/alchemy/native.py:255-280"
  - "src/py/vertebra/extensions/alchemy/broker.py:1-70"
  - "src/py/vertebra/extensions/alchemy/broker.py:375-405"
  - "src/py/vertebra/extensions/alchemy/cache.py:1-40"
  - "src/py/vertebra/extensions/alchemy/cache.py:235-260"
  - "src/py/vertebra/extensions/sqlalchemy/pool.py:1-45"
  - "src/py/vertebra/extensions/apex/__init__.py:1-45"
  - "src/py/vertebra/extensions/apex/openapi.py:1-85"
files:
  - src/py/vertebra/extensions/alchemy/__init__.py
  - src/py/vertebra/extensions/alchemy/broker.py
  - src/py/vertebra/extensions/alchemy/cache.py
  - src/py/vertebra/extensions/alchemy/config.py
  - src/py/vertebra/extensions/alchemy/native.py
  - src/py/vertebra/extensions/alchemy/plugin.py
  - src/py/vertebra/extensions/sqlalchemy/pool.py
  - src/py/vertebra/extensions/apex/__init__.py
  - src/py/vertebra/extensions/apex/openapi.py
tests:
  - src/py/tests/unit/extensions/alchemy/test_cache.py
  - src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/tests/unit/agent/mcp/test_controllers.py
estimated_loc: 260
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-alchemy-plugin
    resource: src/py/vertebra/extensions/alchemy/plugin.py
    title: "Alchemy plugin factories and union config aliases"
  - id: src-alchemy-broker
    resource: src/py/vertebra/extensions/alchemy/broker.py
    title: "Alchemy session broker classes"
  - id: src-apex-openapi
    resource: src/py/vertebra/extensions/apex/openapi.py
    title: "Oracle APEX ORDS and Duality View MCP integration"
tags:
  - naming
  - python
  - alchemy
  - apex
---

# Task t17 — Rename Alchemy session brokers, configs, SchemaServiceMixin, and APEX ORDS/MCP classes

## Objective & Scope Boundary

Rename all Alchemy session broker, config, and cache-mixin classes [^src-alchemy-plugin] [^src-alchemy-broker], finish updating `_BaseSessionBroker` in `sqlalchemy/pool.py`, and rename all four Oracle APEX `Ords*`/`*Mcp*` classes [^src-apex-openapi] with zero aliases. Top-level broker transport imports in `alchemy/{__init__,broker,plugin}.py` (`t13`) and `TypeCodecRegistry` in `alchemy/cache.py` (`t15`) are already updated. Update `test_lease_broker.py` and `test_transport.py` for `*BrokerTransport`, `DBRPC*`, and `*SessionBroker`, and leave `test_exports.py` for `t21`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/alchemy/__init__.py:1-155` — exports and lazy map.
- `src/py/vertebra/extensions/alchemy/config.py:30-165` — `AlchemyAsyncConfig` and `AlchemySyncConfig` dataclass definitions (keep them as `@dataclass`).
- `src/py/vertebra/extensions/alchemy/plugin.py:80-135` — local union type aliases `type AsyncAlchemyConfig = ...` and `type SyncAlchemyConfig = ...` that must be renamed to avoid shadowing.
- `src/py/vertebra/extensions/alchemy/native.py:255-280` — config type checks and error message at line `267`.
- `src/py/vertebra/extensions/alchemy/broker.py:1-70,375-405` — `_BaseSHMSessionBroker`, `SyncSHMSessionBroker`, and `AsyncSHMSessionBroker`.
- `src/py/vertebra/extensions/alchemy/cache.py:1-40,235-260` — `ZeroCopyServiceMixin`.
- `src/py/vertebra/extensions/sqlalchemy/pool.py:1-45` — `_BaseSHMSessionBroker` import.
- `src/py/vertebra/extensions/apex/{__init__,openapi}.py` — `OrdsEndpointSpec`, `OrdsTransportProtocol`, `OrdsMcpSynthesizer`, `DualityViewMcpHandler`.

## Contracts & Edge Cases

- Rename Alchemy classes with zero aliases:
  - `SyncSHMSessionBroker` -> `SyncSessionBroker`
  - `AsyncSHMSessionBroker` -> `AsyncSessionBroker`
  - `_BaseSHMSessionBroker` -> `_BaseSessionBroker`
  - `AlchemyAsyncConfig` -> `AsyncAlchemyConfig` (retain `@dataclass`)
  - `AlchemySyncConfig` -> `SyncAlchemyConfig` (retain `@dataclass`)
  - `ZeroCopyServiceMixin` -> `SchemaServiceMixin`
- Shadowing fix in `src/py/vertebra/extensions/alchemy/plugin.py:101-114`: rename module-private union aliases `AsyncAlchemyConfig` -> `AnyAsyncAlchemyConfig` and `SyncAlchemyConfig` -> `AnySyncAlchemyConfig`. Update annotations at lines `94-95,244,259,262,389,404,407,513,519,524,576,627-628` so they do not shadow `AsyncAlchemyConfig` and `SyncAlchemyConfig` from `config.py`.
- Update error messages in `alchemy/broker.py:383,393` and `alchemy/native.py:267`. Update `*SHMBrokerTransport`, `DbRpc*`, and `*SHMSessionBroker` references in `test_lease_broker.py` and `test_transport.py`.
- Rename Oracle APEX classes with zero aliases:
  - `OrdsEndpointSpec` -> `ORDSEndpointSpec`
  - `OrdsTransportProtocol` -> `ORDSTransportProtocol`
  - `OrdsMcpSynthesizer` -> `ORDSMCPSynthesizer`
  - `DualityViewMcpHandler` -> `DualityViewMCPHandler`

## Test Matrix

- Alchemy cache, native plugin, direct submit, broker lease/transport, and MCP controller unit tests.
- Ruff check across `extensions/alchemy/` and `extensions/apex/`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_cache.py src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py src/py/tests/unit/extensions/broker/test_lease_broker.py src/py/tests/unit/extensions/broker/test_transport.py src/py/tests/unit/agent/mcp/test_controllers.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/alchemy/ src/py/vertebra/extensions/apex/ src/py/vertebra/extensions/sqlalchemy/pool.py
```

## Acceptance Criteria

- Zero occurrences of `*SHMSessionBroker`, `AlchemyAsyncConfig`, `AlchemySyncConfig`, `ZeroCopyServiceMixin`, `Ords*`, or `DualityViewMcpHandler` remain in owned files and tests.
- `AsyncAlchemyConfig` and `SyncAlchemyConfig` remain `@dataclass` subclasses and pass Mypy/Pyright without shadowing `AnyAsyncAlchemyConfig`/`AnySyncAlchemyConfig`.
- All verification commands exit `0`.

## Notes & Discoveries

- `OrdsRestTransport` in `src/py/vertebra/extensions/apex/__init__.py` re-exports a `type` alias defined in undeclared `src/py/vertebra/extensions/apex/gateway.py` and was intentionally left untouched because `gateway.py` is outside `t17`'s `files:` scope and not among the four specified APEX renames.
- Repo-wide mutating `make lint` was not run directly to avoid auto-fixing files owned by parallel workers; scoped `ruff check`, `ruff format --check`, `mypy`, and `pyright` passed with zero errors across all owned source and test files, and `test_exports.py`/`test_proxy.py` remain deferred to `t21`.
- Sandbox `.cache/uv` is read-only; `UV_CACHE_DIR=/tmp/uv-cache` was used with `uv run --no-sync`.

[^src-alchemy-plugin]: `src/py/vertebra/extensions/alchemy/plugin.py` — Alchemy plugin factories and union config aliases.
[^src-alchemy-broker]: `src/py/vertebra/extensions/alchemy/broker.py` — Alchemy session broker classes.
[^src-apex-openapi]: `src/py/vertebra/extensions/apex/openapi.py` — Oracle APEX ORDS and Duality View MCP integration.
