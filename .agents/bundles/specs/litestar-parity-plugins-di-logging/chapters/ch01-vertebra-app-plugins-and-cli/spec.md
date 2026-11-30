---
type: Chapter
flow_id: litestar-parity-plugins-di-logging
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Vertebra App Rename, Plugin Architecture, and CLI Extensions"
description: "Rename App to Vertebra across Python, Rust, tests, and docs; implement AppConfig, all six Litestar plugin protocols, PluginRegistry, dynamic on_app_init expansion, built-in framework plugins, and vtb CLI fixes plus inspection commands."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters: []
replan_trigger: null
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: 6d7a52db
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
  - id: vtb-app
    resource: src/py/vertebra/framework/_app.py::App
    title: "Native App container, route registration, and plugin duck-typing"
  - id: vtb-init
    resource: src/py/vertebra/__init__.py
    title: "Top-level vertebra lazy export surface"
  - id: vtb-framework-init
    resource: src/py/vertebra/framework/__init__.py
    title: "Framework package lazy export surface"
  - id: vtb-cli-plugins
    resource: src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup
    title: "CLIPluginProtocol, VertebraEnv discovery, and entry-point commands"
  - id: vtb-cli-init
    resource: src/py/vertebra/cli/__init__.py::_build_cli
    title: "Root vtb Click group construction and entry-point loading"
  - id: vtb-http-main
    resource: src/rs/vertebra-http/src/main.rs::build_route_table_from_app
    title: "Rust vertebra-server Python App wrapping and embedded worker boot"
  - id: vtb-agent-plugin
    resource: src/py/vertebra/agent/plugin.py::AgentPlugin
    title: "First-party dual native/Litestar AgentPlugin"
  - id: vtb-codegen-plugin
    resource: src/py/vertebra/build/codegen/plugin.py::CodegenPlugin
    title: "First-party multi-target CodegenPlugin"
  - id: vtb-broker-plugin
    resource: src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin
    title: "Database broker plugin mutating app state and dependencies"
  - id: vtb-cli-doc
    resource: .agents/bundles/knowledge/domains/framework/cli.md
    title: "OKF CLI knowledge chapter with vertebra.cli_plugins group drift"
tags:
  - litestar-parity
  - plugins
  - cli
  - framework
  - vertebra-app
---

# Chapter 01: Vertebra App Rename, Plugin Architecture, and CLI Extensions

<!-- truth: start -->
- Users migrating from Litestar 3.0 instantiate `from vertebra import Vertebra` (zero legacy `App` alias across Python, Rust, tests, tools, examples, and docs) and compose extensions through mutable `AppConfig` and `PluginRegistry`.[^research-dossier][^vtb-app][^vtb-init][^vtb-framework-init][^vtb-http-main]
- Six runtime-checkable plugin protocols live in `src/py/vertebra/framework/_plugins.py`: `InitPlugin`/`InitPluginProtocol`, `CLIPlugin`/`CLIPluginProtocol`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, and `OpenAPISchemaPlugin`, plus `PluginProtocol`, `PluginRegistry`, and auto-attached `MsgspecDIPlugin`.[^research-dossier]
- `Vertebra.__init__` runs `on_app_init` in a visited-ID loop until every appended child plugin initializes without suppressing errors. It then freezes `PluginRegistry`, dispatches `receive_route(route)`, publishes `discovery_documents`, and runs `on_app_ready` hooks.[^vtb-app]
- Built-in plugins (`MsgspecDIPlugin`, `OpenAPIPlugin`, `AsyncAPIPlugin`, `AutowirePlugin`, `QueuePlugin`, `ChannelsPlugin`, `SecurityPlugin`, `EmailPlugin`, `DatabasePlugin`) and updated `AgentPlugin`, `CodegenPlugin`, and `BrokerPlugin` mutate `AppConfig` directly, fixing `BrokerPlugin`'s discarded dependency mutation.[^vtb-agent-plugin][^vtb-codegen-plugin][^vtb-broker-plugin]
- `VertebraGroup.group_class = VertebraGroup` keeps nested subgroups as `VertebraGroup` instances instead of nested `VertebraExtensionGroup`s. `vertebra.cli` scans once with diagnostics, app-load errors surface on missing commands, `cli.md` documents `vertebra.cli`, and `vtb info`/`routes`/`schema` ship.[^vtb-cli-plugins][^vtb-cli-init][^vtb-cli-doc]
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Chapter Scope & Non-Goals

This chapter delivers `REQ-01` through `REQ-04` from the root specification [`../../spec.md`](../../spec.md):

- Rename `App` to `Vertebra` with zero backward-compatibility alias across Python source, Rust `src/rs/vertebra-http/src/main.rs` and `dev_proxy.rs`, tests, tooling, examples, OKF knowledge chapters, and user docs.[^vtb-init][^vtb-framework-init][^vtb-http-main]
- Add mutable pre-freeze `AppConfig` (including `discovery_documents` and `on_app_ready`), all six Litestar-parity plugin protocols, `PluginRegistry`, dynamic `on_app_init` child-plugin expansion, and `receive_route` dispatch.
- Implement built-in plugins (`MsgspecDIPlugin`, `OpenAPIPlugin`, `AsyncAPIPlugin`, `AutowirePlugin`, `QueuePlugin`, `ChannelsPlugin`, `SecurityPlugin`, `EmailPlugin`, `DatabasePlugin`) and migrate `AgentPlugin`, `CodegenPlugin`, and `BrokerPlugin` onto `AppConfig`.
- Fix `VertebraGroup.group_class = VertebraGroup`, deduplicate `vertebra.cli` entry-point scanning with warning/debug logging, surface app-load errors on missing commands, align `cli.md`, and add `vtb info`, `vtb routes`, and `vtb schema`.

Out of scope for Chapter 01 (deferred to Chapters 02–04):

- Litestar 3.0 DI v3 container rewrite (`Provider`, `DIRegistry`, `DIContext`) and unified parameter markers (Chapter 02). Built-in plugins except `AutowirePlugin` register plain zero-argument callables on `AppConfig.dependencies` so they work under both DI v2 and DI v3 without `Provide` imports.
- `HTTPException` hierarchy, `exception_handlers` dispatch, RFC 9457 `ProblemDetailsPlugin`, and native hot-path catch-block logging (Chapter 03). Chapter 01 exposes only consumed `AppConfig` fields (`exception_handlers`, `after_exception`, `before_send`, `type_encoders`, `debug`) with zero unwired speculative hook fields.
- Unified `vtb run` logging, Rust `VERTEBRA_LOG_LEVEL`/`VERTEBRA_LOG_FORMAT`, `AccessLogger`, and PyO3 `exc_info` propagation (Chapter 04).

### 1.2 Code Analysis & Seam Summary

| Area | Files Examined | Public Seam and Dependency Category |
| --- | --- | --- |
| Application container & exports | `src/py/vertebra/framework/_app.py:98-762`, `src/py/vertebra/framework/__init__.py:1-150`, `src/py/vertebra/__init__.py:1-156` | `Vertebra` (`App` rename), `AppConfig`, `PluginRegistry`, PEP 562/810 lazy exports[^vtb-init][^vtb-framework-init] |
| Rust server bootstrap | `src/rs/vertebra-http/src/main.rs:61-85,302-340`, `src/rs/vertebra-http/src/dev_proxy.rs:125-140` | `build_route_table_from_app` and `spawn_python_workers` importing `Vertebra`[^vtb-http-main] |
| Internal runtime & routes | `server/_mounts.py`, `server/_realtime.py`, `supervisor/_worker.py`, `_welcome.py`, `welcome.html`, `auth/associations.py`, `agent/{mcp,a2a}/*routes.py` | Internal `isinstance(..., Vertebra)` checks, welcome quickstart snippet, and route annotations |
| Built-in framework subdomains | `framework/{openapi,asyncapi,autowire,channels,security}.py`, `framework/queues/`, `framework/email/`, `db/registry.py` | First-party `InitPlugin`, `ReceiveRoutePlugin`, `DIPlugin`, `OpenAPISchemaPlugin`, `SerializationPlugin`, and `DatabaseRegistry.aclose()` |
| Existing first-party plugins | `src/py/vertebra/agent/plugin.py:83-210`, `src/py/vertebra/build/codegen/plugin.py:94-125`, `src/py/vertebra/extensions/broker/plugin.py:20-115` | `on_app_init(app_config: AppConfig) -> AppConfig` direct mutation; fixes `BrokerPlugin` dependency registration |
| CLI discovery & commands | `src/py/vertebra/cli/plugin_registry.py:61-315`, `src/py/vertebra/cli/__init__.py:41-95`, `src/py/vertebra/cli/init.py:30-57`, `src/py/vertebra/cli/workers.py:94-140` | `VertebraGroup`, `VertebraExtensionGroup`, `discover_entry_point_commands`, `vtb info`, `vtb routes`, `vtb schema` |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **REQ-01 (Clean `Vertebra` Rename)**: Replace `App` with `Vertebra` with zero legacy `App` alias across Python source, Rust (`src/rs/vertebra-http/src/main.rs`), tests, benchmark/PGO/smoke tools, examples, OKF knowledge chapters, and user docs.
- **REQ-02 (`AppConfig`, Six Plugin Protocols, `PluginRegistry`, and Dynamic Expansion)**:
  - `src/py/vertebra/framework/_plugins.py` defines `FieldDefinition`, `InitPluginProtocol`, `InitPlugin`, `CLIPluginProtocol`, `CLIPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`, `PluginProtocol`, `PluginRegistry`, and `MsgspecDIPlugin`.
  - `src/py/vertebra/framework/_config.py` defines mutable `AppConfig` holding `route_handlers`, `dependencies`, `dependency_scopes`, `guards`, `exception_handlers`, `after_exception`, `before_send`, `on_startup`, `on_shutdown`, `plugins`, `state`, `stores`, `openapi_config`, `type_encoders`, `debug`, `cross_origin_isolation`, `tags`, `on_app_init`, `discovery_documents`, and `on_app_ready`, plus `CrossOriginIsolationMode` and `CrossOriginIsolationPolicy`.
  - `Vertebra.__init__` runs `on_app_init` hooks and `InitPluginProtocol.on_app_init` in a `seen: set[int]` loop until every appended child plugin initializes without suppressing errors. It freezes `self.plugins = PluginRegistry(app_config.plugins)`, publishes `discovery_documents`, dispatches `receive_route(route)` in `add_route`, invokes `on_app_ready(self)` callbacks, and closes `stores` during `shutdown()`.
- **REQ-03 (Built-in Framework Plugins & First-Party Migrations)**:
  - Implement `MsgspecDIPlugin` (`DIPlugin`, `OpenAPISchemaPlugin`, `SerializationPlugin`), `OpenAPIPlugin` (`InitPlugin`, `ReceiveRoutePlugin`), `AsyncAPIPlugin` (`InitPlugin`, `ReceiveRoutePlugin`), `AutowirePlugin` (`InitPlugin`), `QueuePlugin` (`InitPlugin`), `ChannelsPlugin` (`InitPlugin`), `SecurityPlugin` (`InitPlugin`), `EmailPlugin` (`InitPlugin`), and `DatabasePlugin` (`InitPlugin`, backed by lock-safe `DatabaseRegistry.aclose()`).
  - Update `AgentPlugin` (`InitPlugin`, `ReceiveRoutePlugin`, using `AppConfig.on_app_ready` for MCP/A2A native mount), `CodegenPlugin` (`InitPlugin`), and `BrokerPlugin` (`InitPlugin`), fixing `BrokerPlugin` so `db_broker` and `db_broker_metrics` register on `Vertebra`.
  - Keep `src/py/vertebra/framework/` and `src/py/vertebra/agent/` free of function-scoped `import` statements outside `__getattr__` per `test_typing.py`.
- **REQ-04 (CLI Inheritance, Single-Pass Discovery, Docs Fix, and Inspection Commands)**:
  - Re-export canonical `CLIPlugin` and `CLIPluginProtocol` from `vertebra.framework._plugins` inside `vertebra.cli.plugin_registry`.
  - Set `VertebraGroup.group_class = VertebraGroup` so nested `@cli.group()` subgroups are plain `VertebraGroup` instances (never nested `VertebraExtensionGroup`s) while inheriting `app`, `env`, and `ctx` injection.
  - Scan `vertebra.cli` entry points once per `VertebraExtensionGroup`, emitting `logger.warning` and `logger.debug(..., exc_info=True)` on plugin load errors. Surface recorded `self._app_load_error` in `get_command` when a command is missing and in `_require_context_env`, keeping `--help` functional.
  - Add `vtb info [--json]`, `vtb routes [--method] [--tag] [--json]`, and `vtb schema [--type openapi|asyncapi] [--format json|yaml] [--output PATH]` in `src/py/vertebra/cli/inspect_cmd.py` and register them in `src/py/vertebra/cli/__init__.py`.
  - Sync OKF knowledge chapters (`cli.md`, `routing-and-app.md`, `subdomains.md`, `live-state.md`, `codegen-and-inertia.md`, `ingress-and-routing.md`), `README.md`, and `docs/`.

### Execution Dependency Graph

```text
Step 1: t01 (_plugins.py, _config.py)
          │
Step 2: t02 (_app.py, __init__.py exports, and all 14 internal src/py/vertebra/ App->Vertebra imports)
          │
Step 3 (parallel, separate files):
  ├── t03 (Rust vertebra-http main.rs, dev_proxy.rs)
  ├── t04 (Server, supervisor, auth & agent-route test suite Vertebra migration)
  ├── t05 (OpenAPIPlugin, AsyncAPIPlugin)
  ├── t06 (AutowirePlugin, ChannelsPlugin, SecurityPlugin)
  ├── t07 (QueuePlugin, EmailPlugin)
  ├── t08 (DatabasePlugin + DatabaseRegistry.aclose)
  ├── t09 (AgentPlugin AppConfig & on_app_ready migration)
  ├── t10 (CodegenPlugin & BrokerPlugin AppConfig migrations)
  ├── t11 (CLI group_class, single-pass discovery, error diagnostics)
  ├── t12 (Remaining 28 unit & integration tests Vertebra sweep)
  └── t13 (Tools, benchmarks, PGO, smoke scripts & docs/examples/*.py)
          │
Step 4 (after t05 + t11):
  └── t14 (vtb info, vtb routes, vtb schema + cli/__init__.py) [depends on t05, t11]
          │
Step 5 (after code/rename/CLI tasks):
  ├── t15 (OKF knowledge chapters sync: 6 files) [depends on t05..t10, t14]
  └── t16 (README.md & docs/ updates + full test_examples.py & make docs) [depends on t03..t14]
```

## 3. Documentation & OKF Knowledge Plan

- `[0/6 OKF files documented]` Update `.agents/bundles/knowledge/domains/framework/{cli,routing-and-app,subdomains,live-state}.md`, `architecture/frontend/codegen-and-inertia.md`, and `architecture/http/ingress-and-routing.md` in `t15`.
- `[0/19 user doc files documented]` Update `README.md` and 18 user-facing `docs/` pages in `t16` (with runnable Python examples in `t13`) from `App` to `Vertebra` and document the plugin lifecycle.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Chapter / Task | Verification Strategy | Canonical Test / Doc Check |
| --- | --- | --- | --- |
| `REQ-01` | `ch01-vertebra-app-plugins-and-cli:t02`, `t03`, `t04`, `t11`, `t12`, `t13`, `t15`, `t16` | `characterization`, `static_validation`, `documentation_validation` | `make lint-all`, `cargo test -p vertebra-http`, targeted `pytest`, `git grep` zero `App` check |
| `REQ-02` | `ch01-vertebra-app-plugins-and-cli:t01`, `t02` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/framework/test_plugins.py src/py/tests/unit/framework/test_app.py -q` |
| `REQ-03` | `ch01-vertebra-app-plugins-and-cli:t01`, `t05`, `t06`, `t07`, `t08`, `t09`, `t10` | `behavior_tdd`, `regression_tdd` | Targeted plugin unit suites across `framework/`, `db/`, `agent/`, `codegen/`, and `extensions/` |
| `REQ-04` | `ch01-vertebra-app-plugins-and-cli:t11`, `t14`, `t15` | `regression_tdd`, `behavior_tdd`, `documentation_validation` | `uv run --no-sync pytest src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/cli/test_cli_inspect.py -q`, `make review-check` |

## 5. Implementation Plan

- [x] [713518f] `t01` — Core Plugin Protocols, `PluginRegistry`, `MsgspecDIPlugin`, and `AppConfig` ([`tasks/t01-plugin-protocols-registry-and-app-config.md`](tasks/t01-plugin-protocols-registry-and-app-config.md))
- [x] [713518f] `t02` — Rename `App` to `Vertebra`, Wire `AppConfig`, Dynamic `on_app_init`, `PluginRegistry`, and Internal Imports ([`tasks/t02-vertebra-container-and-dynamic-plugin-init.md`](tasks/t02-vertebra-container-and-dynamic-plugin-init.md))
- [x] [713518f] `t03` — Rename `App` to `Vertebra` in Rust `vertebra-http` ([`tasks/t03-rust-http-vertebra-rename.md`](tasks/t03-rust-http-vertebra-rename.md))
- [x] [713518f] `t04` — Migrate Server, Supervisor, Auth, and Agent Route Test Suites to `Vertebra` ([`tasks/t04-runtime-auth-and-agent-tests-vertebra-rename.md`](tasks/t04-runtime-auth-and-agent-tests-vertebra-rename.md))
- [x] [713518f] `t05` — Implement `OpenAPIPlugin` and `AsyncAPIPlugin` ([`tasks/t05-openapi-and-asyncapi-plugins.md`](tasks/t05-openapi-and-asyncapi-plugins.md))
- [x] [713518f] `t06` — Implement `AutowirePlugin`, `ChannelsPlugin`, and `SecurityPlugin` ([`tasks/t06-autowire-channels-and-security-plugins.md`](tasks/t06-autowire-channels-and-security-plugins.md))
- [x] [713518f] `t07` — Implement `QueuePlugin` and `EmailPlugin` ([`tasks/t07-queue-and-email-plugins.md`](tasks/t07-queue-and-email-plugins.md))
- [x] [713518f] `t08` — Implement `DatabasePlugin` and Lock-Safe `DatabaseRegistry.aclose` ([`tasks/t08-database-plugin.md`](tasks/t08-database-plugin.md))
- [x] [713518f] `t09` — Migrate `AgentPlugin` to `AppConfig`, `InitPlugin`, `ReceiveRoutePlugin`, and `on_app_ready` ([`tasks/t09-agent-plugin-app-config-migration.md`](tasks/t09-agent-plugin-app-config-migration.md))
- [x] [713518f] `t10` — Migrate `CodegenPlugin` and `BrokerPlugin` to `AppConfig` ([`tasks/t10-codegen-and-broker-plugin-migrations.md`](tasks/t10-codegen-and-broker-plugin-migrations.md))
- [x] [713518f] `t11` — Fix `VertebraGroup.group_class`, Entry-Point Deduplication, and Error Diagnostics ([`tasks/t11-cli-group-inheritance-and-discovery-fix.md`](tasks/t11-cli-group-inheritance-and-discovery-fix.md))
- [x] [713518f] `t12` — Migrate Remaining Unit and Integration Tests to `Vertebra` ([`tasks/t12-remaining-test-suite-vertebra-rename.md`](tasks/t12-remaining-test-suite-vertebra-rename.md))
- [x] [713518f] `t13` — Migrate Tools, Benchmarks, and Runnable Examples to `Vertebra` ([`tasks/t13-tools-benchmarks-and-examples-vertebra-rename.md`](tasks/t13-tools-benchmarks-and-examples-vertebra-rename.md))
- [x] [713518f] `t14` — Add `vtb info`, `vtb routes`, and `vtb schema` CLI Commands ([`tasks/t14-cli-info-routes-and-schema-commands.md`](tasks/t14-cli-info-routes-and-schema-commands.md))
- [x] [396c168] `t15` — Sync OKF Knowledge Chapters (`cli.md`, `routing-and-app.md`, `subdomains.md`, `live-state.md`, `codegen-and-inertia.md`, `ingress-and-routing.md`) ([`tasks/t15-okf-knowledge-chapters-sync.md`](tasks/t15-okf-knowledge-chapters-sync.md))
- [x] [713518f] `t16` — Update `README.md` and User Documentation for `Vertebra` and Plugins ([`tasks/t16-user-docs-and-readme-vertebra-update.md`](tasks/t16-user-docs-and-readme-vertebra-update.md))

## 6. Current State & Remaining Plan Snapshot

- **Status**: `stable` (`state: completed`, `planning_status: complete`, `planning_quality: standard`, `plan_revision: 2`, `plan_commit: a62dae6`).
- **Completed Tasks**: `16 / 16` (`713518f2`, `396c1685`).
- **Next Task**: none.
- **Open Decisions**: None.

[^research-dossier]: `.agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md`
[^vtb-app]: `src/py/vertebra/framework/_app.py::App`
[^vtb-init]: `src/py/vertebra/__init__.py`
[^vtb-framework-init]: `src/py/vertebra/framework/__init__.py`
[^vtb-cli-plugins]: `src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup`
[^vtb-cli-init]: `src/py/vertebra/cli/__init__.py::_build_cli`
[^vtb-http-main]: `src/rs/vertebra-http/src/main.rs::build_route_table_from_app`
[^vtb-agent-plugin]: `src/py/vertebra/agent/plugin.py::AgentPlugin`
[^vtb-codegen-plugin]: `src/py/vertebra/build/codegen/plugin.py::CodegenPlugin`
[^vtb-broker-plugin]: `src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin`
[^vtb-cli-doc]: `.agents/bundles/knowledge/domains/framework/cli.md`
