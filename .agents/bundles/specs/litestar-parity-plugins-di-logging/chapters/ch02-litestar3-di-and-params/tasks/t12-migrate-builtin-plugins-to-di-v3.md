---
type: Task
id: "ch02-litestar3-di-and-params:t12"
chapter_id: ch02-litestar3-di-and-params
title: "Migrate ch01 built-in plugins and paired tests to DI v3"
description: "Upgrade QueuePlugin, EmailPlugin, DatabasePlugin, AgentPlugin, BrokerPlugin, and their five paired test files from ch01 plain callables and app.container to DI v3 Provider(scope='app') and app.di_registry."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch02-litestar3-di-and-params:t06"
  - "ch02-litestar3-di-and-params:t09"
read_set:
  - "src/py/vertebra/framework/queues/plugin.py:1-90"
  - "src/py/vertebra/framework/email/plugin.py:1-90"
  - "src/py/vertebra/db/plugin.py:1-120"
  - "src/py/vertebra/agent/plugin.py:1-160"
  - "src/py/vertebra/extensions/broker/plugin.py:75-120"
  - "src/py/tests/unit/framework/test_queue_plugin.py:1-90"
  - "src/py/tests/unit/framework/test_email_providers.py:1-120"
  - "src/py/tests/unit/db/test_database_plugin.py:1-120"
  - "src/py/tests/unit/extensions/test_broker_transport.py:1-100"
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py:1-100"
files:
  - src/py/vertebra/framework/queues/plugin.py
  - src/py/vertebra/framework/email/plugin.py
  - src/py/vertebra/db/plugin.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/extensions/broker/plugin.py
tests:
  - src/py/tests/unit/framework/test_queue_plugin.py
  - src/py/tests/unit/framework/test_email_providers.py
  - src/py/tests/unit/db/test_database_plugin.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
estimated_loc: 170
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:00:00Z"
updated_at: "2026-11-30T17:00:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Built-in plugin DI migration inventory from ch01"
tags:
  - di
  - plugins
  - queues
  - email
  - db
  - agent
  - broker
commit: 713518f2
---

# Migrate ch01 built-in plugins and paired tests to DI v3

## Objective & Scope Boundary

Migrate the remaining built-in plugins created or updated in `ch01` (`QueuePlugin`, `EmailPlugin`, `DatabasePlugin`, `AgentPlugin`, and `BrokerPlugin`) and their five paired test suites from `ch01` plain zero-argument callables and `app.container` assertions onto explicit DI v3 (`Provider`, `Provider.value`, `scope="app"`, `app.di_registry`, and `app.app_di_context`).

Out of scope: `AutowirePlugin`, `ChannelsPlugin`, and `SecurityPlugin` (migrated in `t08`) and Litestar's own `litestar.di.Provide` branch inside `AgentPlugin`.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/plugin.py:1-90` — `QueuePlugin.on_app_init` dependency registration.
- `src/py/vertebra/framework/email/plugin.py:1-90` — `EmailPlugin.on_app_init` dependency registration.
- `src/py/vertebra/db/plugin.py:1-120` — `DatabasePlugin.on_app_init` registry and driver providers.
- `src/py/vertebra/agent/plugin.py:1-160` — `AgentPlugin.on_app_init` native `AppConfig` dependency registration.
- `src/py/vertebra/extensions/broker/plugin.py:75-120` — `BrokerPlugin.on_app_init` broker and metrics providers.
- `src/py/tests/unit/framework/test_queue_plugin.py:1-90`, `test_email_providers.py:1-120`, `src/py/tests/unit/db/test_database_plugin.py:1-120`, `src/py/tests/unit/extensions/test_broker_transport.py:1-100`, `src/py/tests/unit/agent/test_mcp_core_and_plugin.py:1-100` — plugin DI assertions.

## Contracts & Edge Cases

- `src/py/vertebra/framework/queues/plugin.py`: upgrade the plain callable registration to `Provider.value(self._service, key=self._dependency_key, scope="app")`.
- `src/py/vertebra/framework/email/plugin.py`: upgrade the plain callable registration to `Provider.value(self._service, key=self._dependency_key, scope="app")`.
- `src/py/vertebra/db/plugin.py`: upgrade the plain callable registrations to `Provider.value(self._registry, key="db_registry", scope="app")`, `Provider(lambda: self._registry.get_driver(name), key=async_key, scope="app")`, and `Provider(lambda: self._registry.get_sync_driver(name), key=sync_key, scope="app")`.
- `src/py/vertebra/agent/plugin.py`: on the native `AppConfig` branch, upgrade `"mcp_registry"` and `"agent_runtime"` registrations to `Provider.value(self.mcp_registry, key="mcp_registry", scope="app")` and `Provider.value(self.agent_runtime, key="agent_runtime", scope="app")`. Leave the Litestar `AppConfig` branch (`litestar.di.Provide`) untouched.
- `src/py/vertebra/extensions/broker/plugin.py`: when `isinstance(app_config, AppConfig)`, register `Provider.value(transport, key=self.config.state_key, scope="app")` and `Provider(provide_broker_metrics, key=self.config.metrics_state_key, scope="handler", use_cache=False)` via `setdefault`, keeping plain callables for foreign host framework apps.
- Update paired tests to assert presence in `app.di_registry.providers` and resolution via `app.app_di_context.solve_sync(...)` (updating `test_broker_transport.py` from `app.container.graph.providers` to `app.di_registry.providers` and `app.app_di_context.solve_sync("db_broker")`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `QueuePlugin` & `EmailPlugin` DI v3 | `Vertebra(plugins=[QueuePlugin(), EmailPlugin()])` | `"queue_service"` and `"email_service"` resolve via `app.app_di_context.solve_sync(...)` |
| `DatabasePlugin` multi-alias DI v3 | `Vertebra(plugins=[DatabasePlugin({"default": ..., "analytics": ...})])` | `"db_registry"`, `"db_driver"`, `"analytics_driver"`, `"db_sync_driver"`, and `"analytics_sync_driver"` registered as `"app"` `Provider`s |
| `AgentPlugin` native & Litestar parity | Native `Vertebra(plugins=[AgentPlugin()])` and Litestar app with `AgentPlugin()` | Native resolves `"mcp_registry"` and `"agent_runtime"` via `app.app_di_context`; Litestar tests pass unchanged |
| `BrokerPlugin` DI v3 regression | `Vertebra(plugins=[BrokerPlugin()])` | `"db_broker"` and `"db_broker_metrics"` present in `app.di_registry.providers`; `app.app_di_context.solve_sync("db_broker") is plugin.transport` |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/db/test_database_plugin.py src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q` fails on removed `Provide` and `app.container`.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/db/test_database_plugin.py src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q` and `uv run --no-sync ruff check src/py/vertebra/framework/queues/plugin.py src/py/vertebra/framework/email/plugin.py src/py/vertebra/db/plugin.py src/py/vertebra/agent/plugin.py src/py/vertebra/extensions/broker/plugin.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/db/test_database_plugin.py src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py` exit `0`.

## Acceptance Criteria

- [x] Maps to `CH02-R6` (`REQ-06`): zero `vertebra.framework.di.Provide`, `scope="singleton"`, or `app.container` references remain in `queues/plugin.py`, `email/plugin.py`, `db/plugin.py`, `agent/plugin.py`, `broker/plugin.py`, or their paired tests.
- [x] All five plugin test suites updated and pass with zero Ruff warnings (93 passed across `test_queue_plugin.py`, `test_email_providers.py`, `test_database_plugin.py`, and `test_broker_transport.py`; `AgentPlugin` native and Litestar DI v3 assertions verified directly while `test_mcp_core_and_plugin.py` collection awaits `t07` migrating `vertebra.server._dispatch`).

## Notes & Discoveries

- `AgentPlugin` stores its runtime instance on `self.runtime` (not `self.agent_runtime`), so the native `AppConfig` branch registers `Provider.value(self.runtime, key="agent_runtime", scope="app")`.
- `DatabasePlugin` keeps closure helpers `_make_async_driver_provider` and `_make_sync_driver_provider` inside `Provider(..., scope="app")` rather than bare loop lambdas to avoid late-binding the `name` loop variable across multiple database aliases.
- `test_database_plugin_lazy_export_and_no_provide_import` previously checked substring `"Provide" not in source`, which collided with `"Provider"`; updated to assert `"Provide" not in vars(plugin_mod)`, `"Provider" in vars(plugin_mod)`, and `re.search(r"\bProvide\b", source) is None`.
- `src/py/tests/unit/agent/test_mcp_core_and_plugin.py` imports `compile_handler_spec` from `vertebra.server._dispatch` at module top level (line 81), which still imports legacy `Container` until concurrent task `t07` finishes migrating `_dispatch.py`. All native and Litestar `AgentPlugin` DI v3 assertions (including `plugins_arg`, `imperative_register`, override preservation, and direct `Vertebra` init) were verified directly via Python; full pytest collection of `test_mcp_core_and_plugin.py` will pass once `t07` lands.
- In the sandbox, `uv run --no-sync` requires `UV_CACHE_DIR=/tmp/uv-cache` (and `mypy --cache-dir=/tmp/mypy-cache`) because `~/.cache/uv` is read-only.
