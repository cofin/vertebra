---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t10"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Migrate CodegenPlugin and BrokerPlugin to AppConfig"
description: "Update CodegenPlugin (InitPlugin) and BrokerPlugin (InitPlugin) to mutate Vertebra AppConfig directly, fix BrokerPlugin's discarded dependency registration bug, and verify codegen and broker unit tests."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/py/vertebra/build/codegen/plugin.py:94-130"
  - "src/py/vertebra/extensions/broker/plugin.py:1-120"
  - "src/py/vertebra/framework/_plugins.py::InitPlugin"
  - "src/py/tests/unit/extensions/test_broker_transport.py:1-80"
files:
  - src/py/vertebra/build/codegen/plugin.py
  - src/py/vertebra/extensions/broker/plugin.py
tests:
  - src/py/tests/unit/extensions/test_codegen_suite.py
  - src/py/tests/unit/codegen/test_codegen_extractor.py
  - src/py/tests/unit/extensions/test_broker_transport.py
estimated_loc: 140
plan_revision: 2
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
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: vtb-codegen-plugin
    resource: src/py/vertebra/build/codegen/plugin.py::CodegenPlugin
    title: "First-party multi-target CodegenPlugin"
  - id: vtb-broker-plugin
    resource: src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin
    title: "Database broker plugin mutating app state and dependencies"
tags:
  - plugins
  - codegen
  - broker
  - regression
commit: 713518f2
---

# t10: Migrate CodegenPlugin and BrokerPlugin to AppConfig

## Objective & Scope Boundary

Migrate `CodegenPlugin` and `BrokerPlugin` to inherit `InitPlugin` and mutate `AppConfig` directly. Fix the bug where `BrokerPlugin.on_app_init` mutated a shallow copy returned by `App.dependencies` and discarded `db_broker` and `db_broker_metrics`, and migrate `test_codegen_extractor.py` to `Vertebra`.

Out of scope: modifying Valibot/Zod/TypeScript generator formats, changing SHM broker ring/lease transport behavior, or adding unused `ReceiveRoutePlugin` state on `CodegenPlugin` (since `emit_all` consumes `RouteCollector` output).

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/plugin.py:94-130` (`CodegenPlugin`)
- `src/py/vertebra/extensions/broker/plugin.py:1-120` (`BrokerPlugin.__init__`, `on_app_init`)
- `src/py/vertebra/framework/_plugins.py::InitPlugin`
- `src/py/tests/unit/extensions/test_broker_transport.py:1-80` (existing `BrokerPlugin` tests)

## Symbol & Signature Contracts

### `src/py/vertebra/build/codegen/plugin.py`

- `class CodegenPlugin(InitPlugin)`:
  - `on_app_init(self, app_config: Any) -> Any`: installs `CODEGEN_STATE_KEY` onto `app_config.state` (both native `AppConfig` dict and Litestar `State`) and returns `app_config`.
- Update `test_codegen_extractor.py` to `Vertebra` and add a `Vertebra(route_handlers=[hello], plugins=[CodegenPlugin()])` test in `test_codegen_suite.py`.

### `src/py/vertebra/extensions/broker/plugin.py`

- `class BrokerPlugin(InitPlugin)`:
  - `on_app_init(self, app_config: Any) -> Any`:
    - Calls `BrokerEngineDiscovery.register_installed()` and registers the partition on `self._transport`.
    - Sets `target_state[self.config.state_key] = self._transport`, `target_state["db_broker"] = self._transport`, and `target_state["db_broker_plugin"] = self` on `app_config.state` (preserving attribute-based state support for non-dict host frameworks).
    - When `isinstance(app_config.dependencies, dict)`: inserts plain zero-argument callables for `self.config.state_key` (`"db_broker"`) and `self.config.metrics_state_key` (`"db_broker_metrics"`) via `setdefault` so `Vertebra.__init__` freezes them into `self._dependencies` and `self._container`.
    - Returns `app_config`.

## Edge Cases & Error Semantics

- `Vertebra(plugins=[BrokerPlugin()])` makes `app.dependencies["db_broker"]` and `app.dependencies["db_broker_metrics"]` present and resolvable from `app.container`.
- Custom `BrokerConfig(state_key="custom_broker", metrics_state_key="custom_metrics")` registers the custom keys in both `app.state` and `app.dependencies`.
- Existing user-defined dependencies under the same key are preserved via `setdefault`.
- Calling `CodegenPlugin().on_app_init(litestar_app_config)` or `BrokerPlugin().on_app_init(mock_host_app)` preserves host-framework compatibility and returns the passed config/app object.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `CodegenPlugin` on `Vertebra` | `Vertebra(route_handlers=[hello], plugins=[CodegenPlugin()])` | `app.state["codegen"]` is `CodegenConfig`; `app.plugins.get(CodegenPlugin)` succeeds |
| `RouteCollector` extraction | `RouteCollector().collect(Vertebra(route_handlers=[...]))` | Extracts route metadata identically |
| Regression: `BrokerPlugin` DI persisted | `app = Vertebra(plugins=[BrokerPlugin()])` | `"db_broker"` and `"db_broker_metrics"` present in `app.dependencies` and `app.container.graph.providers`; resolving `"db_broker"` returns `plugin.transport` |
| Custom `BrokerConfig` keys | `BrokerConfig(state_key="primary_broker", metrics_state_key="primary_metrics")` | Custom keys registered in `app.dependencies` and `app.state` |
| Host-framework attribute state | SimpleNamespace `state` + `zpages` | Preserves attribute assignment and zpages registration |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_codegen_suite.py src/py/tests/unit/codegen/test_codegen_extractor.py src/py/tests/unit/extensions/test_broker_transport.py -q
uv run --no-sync ruff check src/py/vertebra/build/codegen/plugin.py src/py/vertebra/extensions/broker/plugin.py src/py/tests/unit/extensions/test_codegen_suite.py src/py/tests/unit/codegen/test_codegen_extractor.py src/py/tests/unit/extensions/test_broker_transport.py
uv run --no-sync mypy src/py/vertebra/build/codegen/plugin.py src/py/vertebra/extensions/broker/plugin.py
uv run --no-sync pyright src/py/vertebra/build/codegen/plugin.py src/py/vertebra/extensions/broker/plugin.py
```

## Acceptance Criteria

- The `BrokerPlugin` regression test fails against the old copy-mutation behavior and passes with `AppConfig` wiring.
- `CodegenPlugin` and `BrokerPlugin` subclass `InitPlugin`, return `app_config`, and pass pytest, Ruff, Mypy, and Pyright.

## Notes & Discoveries

- `build/codegen/_metadata.py` and `build/codegen/protobuf.py` `App -> Vertebra` renames land in `t02`, keeping `t10` focused on plugin contracts and tests.
