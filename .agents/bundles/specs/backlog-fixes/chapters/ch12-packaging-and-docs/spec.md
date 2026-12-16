---
type: Spec
flow_id: backlog-fixes
parent_flow: backlog-fixes
chapter_id: ch12-packaging-and-docs
title: "Packaging Split and OKF Knowledge Sync"
description: "Ship framework-free data extensions in vertebra-core with aligned entry points and wheel/import checks (#552), update stale OKF limitation chapters (#529), and sync AGENTS.md and CHANGELOG.md."
status: draft
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-cli-and-logging
  - ch02-agent-protocols
  - ch03-build-codegen-grpc-apex
  - ch04-postgres-and-oracle
  - ch05-duckdb-sqlite-bigquery-spanner-databricks
  - ch06-mssql-db2-sybase-mongodb-datafusion
  - ch07-redis-valkey-cloud-tls-driver-api
  - ch08-queues-broker-shm-cache-pubsub
  - ch09-sqlspec-sqlalchemy-host-extensions
  - ch10-framework-server-security-storage
  - ch11-typescript-client
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch12-packaging-and-docs
current_task: ch12:t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-15T22:55:00Z"
tags:
  - packaging
  - wheels
  - import-boundaries
  - okf-docs
  - limitations
  - changelog
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-fixes/spec.md"
    title: "Backlog Fixes Stacked PR Suite Root Specification"
  - id: core-pyproject
    resource: "repo:pyproject.toml"
    title: "vertebra-core package metadata, entry points, and Maturin wheel rules"
  - id: server-pyproject
    resource: "repo:src/rs/vertebra-http/pyproject.toml"
    title: "vertebra-server package metadata, entry points, and Maturin wheel rules"
  - id: alchemy-broker
    resource: "repo:src/py/vertebra/extensions/alchemy/broker.py"
    title: "SQLAlchemy session broker and lazy BrokerPlugin export seam"
  - id: sqlspec-plugin
    resource: "repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig"
    title: "SQLSpec SHM broker proxy configs and lazy BrokerPlugin export seam"
  - id: broker-init
    resource: "repo:src/py/vertebra/extensions/broker/__init__.py"
    title: "Broker package facade with lazy BrokerPlugin resolution"
  - id: wheel-verify
    resource: "repo:tools/scripts/_wheel_verify.py::verify_slim_core_wheel"
    title: "Isolated core and server wheel payload, overlap, and entry-point verifier"
  - id: verify-wheels
    resource: "repo:tools/scripts/verify_wheels.py::verify_isolated_venv_contract"
    title: "Companion and core+driver isolated virtualenv smoke runner"
  - id: import-boundaries
    resource: "repo:src/py/tests/unit/test_import_boundaries.py::test_top_level_packages_do_not_import_upward"
    title: "Static AST and subprocess import boundary test suite"
  - id: ext-wheel-tests
    resource: "repo:src/py/tests/unit/build/packaging/test_extension_wheels.py"
    title: "Packaging manifest and SQLAlchemy dialect entry-point unit tests"
  - id: opt-wheel-tests
    resource: "repo:src/py/tests/unit/db/test_optional_driver_wheels.py::verify_slim_core_wheel"
    title: "Optional driver wheel and core/server split verification unit tests"
  - id: workflow-doc
    resource: "repo:.agents/bundles/knowledge/workflow.md"
    title: "Project workflow, wheel checks, and OKF validation rules"
---

# Chapter 12: Packaging Split and OKF Knowledge Sync

<!-- truth: start -->
- Resolves issues `#552` and `#529` as the final stacked PR after `ch01` through `ch11`, owning all packaging manifest splits, wheel/import boundary tests, OKF limitation chapter corrections, `AGENTS.md`, and `CHANGELOG.md`[^root-spec].
- `vertebra-core` (`pyproject.toml`) ships `vertebra/extensions/__init__.py`, `vertebra/extensions/storage_common.py`, and framework-free data extensions (`sqlalchemy` minus `store.py`, `sqlspec` minus `native.py` and `store.py`, `alchemy` minus `native.py`/`providers.py`/`exceptions.py`, and `broker` minus `plugin.py`) alongside `vtb` and `[project.entry-points."sqlalchemy.dialects"]`[^core-pyproject][^broker-init].
- `vertebra-server` (`src/rs/vertebra-http/pyproject.toml`) keeps host/protocol extensions (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`) and the seven server-only modules (`extensions/alchemy/{native,providers,exceptions}.py`, `extensions/sqlspec/{native,store}.py`, `extensions/sqlalchemy/store.py`, `extensions/broker/plugin.py`), declaring only `vertebra.agent.host_adapters`, `vertebra.cli.*`, and `vertebra.server.lifespan_hooks` entry points with zero shared files[^server-pyproject].
- `extensions/alchemy/broker.py` and `extensions/sqlspec/plugin.py` resolve `BrokerPlugin` lazily via `TYPE_CHECKING` and `__getattr__` so importing `vertebra.extensions.alchemy`, `vertebra.extensions.sqlspec`, and `vertebra.extensions.broker` in a core-only install never imports `vertebra.framework`[^alchemy-broker][^sqlspec-plugin].
- Wheel verifiers (`_wheel_verify.py`, `verify_wheels.py`) and `test_import_boundaries.py` enforce zero upward imports from core modules, separate entry-point sets, zero shared archive files, and core-plus-driver resolution of `postgresql+vertebra://`, SQLSpec configs, and `vertebra.extensions.broker`[^wheel-verify][^verify-wheels][^import-boundaries].
- Every stale or deferred OKF limitation chapter from `ch01` through `ch11` (`logging`, `dispatch-and-runtime-logging`, `mcp`, `embeddings`, `database-driver`, `postgres`, `sqlite`, `rust-driver-crate`, `gcp-bigquery-and-spanner-drivers`, `redis`, `valkey`, `shm-broker`, `object-storage`, `sqlspec`, `sqlalchemy`, `alchemy`, `framework-extension`, `distributed-queues-and-email`, `plugin`, `server-runtime`, `providers-ui-and-workflow`, `codegen-grpc-apex-broker`, `typescript-client`, `client-and-packaging`), `packaging-and-pgo.md`, `workflow.md`, `AGENTS.md`, and `CHANGELOG.md` are synced against live code and verified with `bb okf validate --strict` and `make review-check`[^workflow-doc].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Issue Mapping

This chapter closes the final two issues in `backlog-fixes` once all code chapters (`ch01` through `ch11`) are settled[^root-spec]:

- **`#552` (`ch12:t01`–`ch12:t04`)**: Move framework-free data extensions (`sqlalchemy`, `sqlspec`, `alchemy` core modules, `broker` core modules, `extensions/__init__.py`, and `extensions/storage_common.py`) into `vertebra-core`. Keep host/protocol extensions and the seven framework-coupled modules in `vertebra-server`. Align `[project.entry-points]` in `pyproject.toml` and `src/rs/vertebra-http/pyproject.toml`, preserve all entry points in editable dev installs, and enforce the split in `_wheel_verify.py`, `verify_wheels.py`, `test_extension_wheels.py`, `test_optional_driver_wheels.py`, and `test_import_boundaries.py`[^core-pyproject][^server-pyproject][^wheel-verify][^import-boundaries].
- **`#529` (`ch12:t05`–`ch12:t14`)**: Correct stale claims across every OKF limitation chapter deferred by `ch01`–`ch11`. Updates cover `external_account` WIF, companion wheel counts (`14`/`16`), Redis `6.2+` `XAUTOCLAIM`, removed `adk`/`vite` extras, create-only multipart statements, `VertebraVitePlugin`/`_adk/`/`sqlspec>=0.75.1` drift, pinned BigQuery/Spanner gRPC TLS gaps (`#538`/`#486`), live-service test limits, and `ch01`–`ch11` fixes. Sync `packaging-and-pgo.md`, `workflow.md`, `AGENTS.md`, and `CHANGELOG.md`, and pass strict OKF validation[^workflow-doc]. `docs/reference/cli.md` is owned by `ch01:t08` -> `ch09:t09` and is not duplicated in `ch12`.

### 1.2 Coordination & File Ownership

- `ch12` depends on `ch01` through `ch11` so `ch09` edits inside `extensions/{alchemy,sqlspec,sqlalchemy}` and `ch01`–`ch11` behavior fixes settle before packaging verification and OKF doc sync run.
- Inside `ch12`, `t01` -> `t02` -> `t03` and `t01`+`t02` -> `t04` serialize edits across `alchemy/broker.py`, `sqlspec/plugin.py`, wheel manifests, wheel verifiers, and `test_import_boundaries.py`.
- Documentation tasks `t05`, `t06`, `t07`, and `t10`–`t14` edit separate limitation chapters (`<= 3` files each, zero shared files); `t08` waits for `t02`–`t04` before syncing packaging docs; `t09` waits for `t05`–`t08` and `t10`–`t14` before updating `AGENTS.md` and `CHANGELOG.md` and running `bb okf validate --strict`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C12.R1`..`C12.R7`)

- **`C12.R1` (`#552` -> `ch12:t01`)**: Replace eager `from vertebra.extensions.broker import (..., BrokerPlugin, ...)` in `extensions/alchemy/broker.py` and `extensions/sqlspec/plugin.py` with `TYPE_CHECKING` imports plus `__getattr__` lazy resolution, preserving `__all__` and `BrokerPlugin` attribute identity when `vertebra-server` is installed[^alchemy-broker][^sqlspec-plugin].
- **`C12.R2` (`#552` -> `ch12:t02`)**: Update `[tool.maturin]` and `[project.entry-points]` in `pyproject.toml` and `src/rs/vertebra-http/pyproject.toml` so `vertebra-core` ships framework-free data extensions plus `sqlalchemy.dialects` and `vtb`, while `vertebra-server` ships server-only extensions plus `vertebra.agent.host_adapters`, `vertebra.cli.*`, and `vertebra.server.lifespan_hooks`, with exact complementary file sets and preserved editable dev entry points[^core-pyproject][^server-pyproject][^ext-wheel-tests].
- **`C12.R3` (`#552` -> `ch12:t03`)**: Update `_wheel_verify.py` (`_SLIM_CORE_FORBIDDEN_PREFIXES`, `_SERVER_REQUIRED_PREFIXES`, `verify_slim_core_wheel`, `verify_server_wheel`) and `verify_wheels.py` (`verify_isolated_venv_contract` / core smoke) to check required core data extensions, entry-point group separation, zero shared archive files, and isolated `vertebra-core` + `vertebra-postgres` execution of `postgresql+vertebra://`, SQLSpec configs, and `vertebra.extensions.broker` without `BrokerPlugin`, updating `test_optional_driver_wheels.py` fixtures (including `.dist-info/entry_points.txt` in `_base_server_wheel_entries`)[^wheel-verify][^verify-wheels][^opt-wheel-tests].
- **`C12.R4` (`#552` -> `ch12:t04`)**: Add static AST and isolated subprocess tests in `test_import_boundaries.py` proving nothing shipped in `vertebra-core` imports `framework`, `server`, `cli`, `supervisor`, `agent`, `build`, `testing`, or server-only extensions at import time, and proving `postgresql+vertebra://`, SQLSpec adapter configs, and `vertebra.extensions.broker` import cleanly with framework/server blocked[^import-boundaries].
- **`C12.R5` (`#529` -> `ch12:t05`, `ch12:t06`, `ch12:t07`, `ch12:t10`–`ch12:t14`)**: Audit and update every stale or deferred OKF limitation chapter from `ch01`–`ch11` (`embeddings-limitations.md`, `database-driver-limitations.md`, `redis-limitations.md`, `object-storage-limitations.md`, `sqlspec-limitations.md`, `framework-extension-limitations.md`, `providers-ui-and-workflow-limitations.md`, `codegen-grpc-apex-broker-limitations.md`, `typescript-client-limitations.md`, `logging-limitations.md`, `dispatch-and-runtime-logging-limitations.md`, `mcp-limitations.md`, `postgres-limitations.md`, `sqlite-limitations.md`, `rust-driver-crate-limitations.md`, `gcp-bigquery-and-spanner-drivers.md`, `valkey-limitations.md`, `shm-broker-limitations.md`, `sqlalchemy-limitations.md`, `alchemy-limitations.md`, `distributed-queues-and-email.md`, `plugin-limitations.md`, `server-runtime-limitations.md`) against live source, including pinned BigQuery/Spanner gRPC TLS gaps (`#538`/`#486`, `Refs`) and live-service-only cloud/enterprise test notes.
- **`C12.R6` (`#529`, `#552` -> `ch12:t08`)**: Sync `client-and-packaging-limitations.md`, `packaging-and-pgo.md`, and `workflow.md` with the `#552` core/server data extension split and final verification targets[^workflow-doc].
- **`C12.R7` (`#529`, `#552` -> `ch12:t09`)**: Update `AGENTS.md` and `CHANGELOG.md` (`## Unreleased`) for `ch01`–`ch12` and `#552`, and pass `bb okf validate --strict` and `make review-check`.

### Non-Goals

- Do not create a third PyPI package (`vertebra-data-extensions`) or ship `vertebra-server` CLI entry points inside `vertebra-core`.
- Do not modify `extensions/alchemy/{native,providers,exceptions}.py`, `extensions/sqlspec/{native,store}.py`, `extensions/sqlalchemy/store.py`, or `extensions/broker/plugin.py` to remove `vertebra.framework` coupling; those seven modules stay in `vertebra-server`.
- Do not fabricate live cloud or enterprise database execution results in OKF docs; document offline mock/unit coverage explicitly.

### Failure Modes

- **Eager `BrokerPlugin` leak**: Any top-level `from vertebra.extensions.broker import BrokerPlugin` in `alchemy/broker.py` or `sqlspec/plugin.py` forces `broker/__getattr__` to import `broker.plugin` and `vertebra.framework`, breaking core-only imports.
- **Maturin glob asymmetry**: Because `maturin` with `python-packages = ["vertebra"]` includes all `src/py/vertebra/**/*.py` unless excluded, adding a module under `extensions/sqlalchemy`, `extensions/sqlspec`, `extensions/alchemy`, or `extensions/broker` without updating `src/rs/vertebra-http/pyproject.toml` `exclude` creates shared archive files caught by `verify_server_wheel`.
- **OKF citation or link drift**: Editing limitation chapters without updating `sources:` and `[^id]` references or introducing relative link errors triggers `bb okf validate --strict` or `make review-check` failures.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Core vs Server `BrokerPlugin` Seam (`#552`) | Move `BrokerPlugin` to `TYPE_CHECKING` + `__getattr__` inside `alchemy/broker.py`[^alchemy-broker] and `sqlspec/plugin.py`[^sqlspec-plugin], matching `broker/__init__.py`[^broker-init] | (B) Delete `BrokerPlugin` from `alchemy.broker` and `sqlspec.plugin` `__all__`; (C) Split `alchemy`/`sqlspec` into separate packages | **Depth:** high (`__all__` and dev-env imports keep working); **Locality:** 2 modules; **Adapters:** `0`, whereas (B) breaks existing callers and (C) breaks public import paths. |
| Wheel Payload & Entry-Point Split (`#552`) | Exact complementary `exclude`/`include` globs and separate `[project.entry-points]` in `pyproject.toml`[^core-pyproject] and `src/rs/vertebra-http/pyproject.toml`[^server-pyproject] | (B) Ship all `extensions/` in `vertebra-core`; (C) Ship a 3rd `vertebra-data-extensions` wheel | **Depth:** high (`0` framework deps in core); **Locality:** 2 manifests + verifier updates; **Adapters:** `0` new PyPI distributions, whereas (B) leaks framework modules and (C) expands release CI. |
| OKF & Shared Doc Batching (`#529`) | Group all 23 limitation chapters into 8 separate `<= 3`-file tasks (`t05`–`t07`, `t10`–`t14`), packaging docs (`t08`), and root `AGENTS.md`+`CHANGELOG.md`+validation (`t09`) | (B) One 28-file task; (C) One task per markdown file | **Depth:** high (topic-coherent edits within 3 files/task); **Locality:** zero shared files across tasks; **Adapters:** `0`, avoiding oversized worker runs and file churn. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/10 document groups planned]`

| Target | Planned Update | Owning Task |
| --- | --- | --- |
| `domains/agent/embeddings-limitations.md`, `domains/data/database-driver-limitations.md`, `domains/data/redis-limitations.md` | Fix `external_account` WIF, companion wheel counts (`14`/`16`), Redis `6.2+` `XAUTOCLAIM`, `ch04`–`ch07` capabilities, and live-service test limits (`#529`) | `ch12:t05` |
| `domains/storage/object-storage-limitations.md`, `domains/extensions/sqlspec-limitations.md`, `domains/framework/framework-extension-limitations.md` | Fix create-only multipart contradictions, remove `extra="adk"`/`_adk/`/`>=0.75.1` and `extra="vite"`/`VertebraVitePlugin`/`PY-07` drift (`#529`) | `ch12:t06` |
| `domains/agent/providers-ui-and-workflow-limitations.md`, `domains/extensions/codegen-grpc-apex-broker-limitations.md`, `domains/frontend/typescript-client-limitations.md` | Sync resolved `ch02`, `ch03`, `ch08`, and `ch11` limitations against live code (`#529`) | `ch12:t07` |
| `domains/frontend/client-and-packaging-limitations.md`, `domains/frontend/packaging-and-pgo.md`, `workflow.md` | Document core vs server data extension wheel split and updated wheel checks (`#529`, `#552`) | `ch12:t08` |
| `domains/telemetry/logging-limitations.md`, `domains/server/dispatch-and-runtime-logging-limitations.md`, `domains/agent/mcp-limitations.md` | Sync resolved `ch01`, `ch02`, and `ch10` logging, dispatch, and MCP/A2A/ACP limitations (`#529`) | `ch12:t10` |
| `domains/data/postgres-limitations.md`, `domains/data/sqlite-limitations.md`, `domains/data/rust-driver-crate-limitations.md` | Sync resolved `ch04`–`ch07` and `ch09` Postgres, SQLite, and cross-crate Rust driver limitations (`#529`) | `ch12:t11` |
| `domains/data/gcp-bigquery-and-spanner-drivers.md`, `domains/data/valkey-limitations.md`, `domains/data/shm-broker-limitations.md` | Record pinned BigQuery (`#538`) and Spanner (`#486`) gRPC TLS gaps (`Refs`), sync Valkey (`ch07`) and SHM broker/DB-API (`ch05`, `ch08`) (`#529`) | `ch12:t12` |
| `domains/extensions/sqlalchemy-limitations.md`, `domains/extensions/alchemy-limitations.md`, `domains/framework/distributed-queues-and-email.md` | Sync resolved `ch05`, `ch08`, and `ch09` SQLAlchemy, Alchemy/cache invalidation, queue backends, and email transports (`#529`) | `ch12:t13` |
| `domains/framework/plugin-limitations.md`, `domains/server/server-runtime-limitations.md` | Sync resolved `ch08`, `ch09`, and `ch10` plugin, security, streaming, SHM pub/sub, and heap profile limitations (`#529`) | `ch12:t14` |
| `AGENTS.md`, `CHANGELOG.md` | Sync packaging/verification guidance and `## Unreleased` backlog summary, then pass `bb okf validate --strict` (`#529`, `#552`) | `ch12:t09` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Target Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `C12.R1` Lazy `BrokerPlugin` exports | `#552` | `"ch12:t01"` | `extensions/alchemy/broker.py`, `extensions/sqlspec/plugin.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_exports.py src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short` |
| `C12.R2` Core/server wheel & entry-point split | `#552` | `"ch12:t02"` | `pyproject.toml`, `src/rs/vertebra-http/pyproject.toml` | `uv run --no-sync pytest src/py/tests/unit/build/packaging/test_extension_wheels.py -q --tb=short` |
| `C12.R3` Wheel verifiers & isolated venv smoke | `#552` | `"ch12:t03"` | `tools/scripts/_wheel_verify.py`, `tools/scripts/verify_wheels.py` | `make core-wheel-check && make server-wheel-check && make postgres-wheel-check` |
| `C12.R4` AST & subprocess import boundaries | `#552` | `"ch12:t04"` | `src/py/tests/unit/test_import_boundaries.py` | `uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short` |
| `C12.R5` Google Cloud, driver count, Redis limitations | `#529` | `"ch12:t05"` | `embeddings-limitations.md`, `database-driver-limitations.md`, `redis-limitations.md` | `bb okf validate --strict --json` |
| `C12.R5` Storage, SQLSpec, framework limitations | `#529` | `"ch12:t06"` | `object-storage-limitations.md`, `sqlspec-limitations.md`, `framework-extension-limitations.md` | `bb okf validate --strict --json` |
| `C12.R5` Agent, gRPC/APEX/broker, TS limitations | `#529` | `"ch12:t07"` | `providers-ui-and-workflow-limitations.md`, `codegen-grpc-apex-broker-limitations.md`, `typescript-client-limitations.md` | `bb okf validate --strict --json` |
| `C12.R6` Packaging & workflow OKF docs | `#529`, `#552` | `"ch12:t08"` | `client-and-packaging-limitations.md`, `packaging-and-pgo.md`, `workflow.md` | `bb okf validate --strict --json && make review-check` |
| `C12.R5` Logging, dispatch logging, MCP limitations | `#529` | `"ch12:t10"` | `logging-limitations.md`, `dispatch-and-runtime-logging-limitations.md`, `mcp-limitations.md` | `bb okf validate --strict --json` |
| `C12.R5` Postgres, SQLite, Rust driver crate limitations | `#529` | `"ch12:t11"` | `postgres-limitations.md`, `sqlite-limitations.md`, `rust-driver-crate-limitations.md` | `bb okf validate --strict --json` |
| `C12.R5` BigQuery/Spanner (`Refs` `#486`/`#538`), Valkey, SHM broker | `#529` | `"ch12:t12"` | `gcp-bigquery-and-spanner-drivers.md`, `valkey-limitations.md`, `shm-broker-limitations.md` | `bb okf validate --strict --json` |
| `C12.R5` SQLAlchemy, Alchemy, queues/email docs | `#529` | `"ch12:t13"` | `sqlalchemy-limitations.md`, `alchemy-limitations.md`, `distributed-queues-and-email.md` | `bb okf validate --strict --json` |
| `C12.R5` Plugin and server runtime limitations | `#529` | `"ch12:t14"` | `plugin-limitations.md`, `server-runtime-limitations.md` | `bb okf validate --strict --json` |
| `C12.R7` `AGENTS.md`, `CHANGELOG.md`, final validation | `#529`, `#552` | `"ch12:t09"` | `AGENTS.md`, `CHANGELOG.md` | `bb okf validate --strict --json && make lint-all` |

## 5. Implementation Plan

- [ ] t01 — Make BrokerPlugin lazy in alchemy/broker and sqlspec/plugin (#552) (tasks/t01-lazy-broker-plugin-exports.md)
- [ ] t02 — Split data extensions and entry points between core and server wheels (#552) (tasks/t02-split-wheel-manifests-and-entry-points.md)
- [ ] t03 — Enforce data extension split and core+driver smoke in wheel verifiers (#552) (tasks/t03-wheel-verifiers-and-isolated-smoke.md)
- [ ] t04 — Add AST and subprocess core-wheel import boundary tests (#552) (tasks/t04-core-import-boundary-tests.md)
- [ ] t05 — Update Google Cloud auth, driver count, and Redis limitation chapters (#529) (tasks/t05-sync-gcp-driver-redis-limitations.md)
- [ ] t06 — Align storage, SQLSpec, and framework extension limitation chapters (#529) (tasks/t06-sync-storage-sqlspec-framework-limitations.md)
- [ ] t07 — Sync workflow, gRPC/APEX/broker, and TypeScript client limitation chapters (#529) (tasks/t07-sync-agent-grpc-ts-limitations.md)
- [ ] t08 — Update packaging knowledge docs and workflow for core data extensions (#529, #552) (tasks/t08-sync-packaging-and-workflow-docs.md)
- [ ] t09 — Update AGENTS.md, CHANGELOG.md, and validate strict OKF bundle (#529, #552) (tasks/t09-sync-agents-changelog-and-okf-validate.md)
- [ ] t10 — Sync logging, dispatch logging, and MCP limitation chapters (#529) (tasks/t10-sync-logging-and-mcp-limitations.md)
- [ ] t11 — Sync Postgres, SQLite, and Rust driver crate limitation chapters (#529) (tasks/t11-sync-postgres-sqlite-rust-driver-limitations.md)
- [ ] t12 — Sync BigQuery/Spanner, Valkey, and SHM broker limitation chapters (#529) (tasks/t12-sync-gcp-valkey-shm-broker-limitations.md)
- [ ] t13 — Sync SQLAlchemy, Alchemy, and queues/email knowledge chapters (#529) (tasks/t13-sync-sqlalchemy-alchemy-queues-email-docs.md)
- [ ] t14 — Sync plugin and server runtime limitation chapters (#529) (tasks/t14-sync-plugin-and-server-runtime-limitations.md)
### Tasks

- [ ] `"ch12:t01"` — Make `BrokerPlugin` lazy in `extensions/alchemy/broker.py` and `extensions/sqlspec/plugin.py` (`#552`)
- [ ] `"ch12:t02"` — Split framework-free data extensions and `[project.entry-points]` between `pyproject.toml` and `src/rs/vertebra-http/pyproject.toml` (`#552`)
- [ ] `"ch12:t03"` — Update `_wheel_verify.py`, `verify_wheels.py`, and `test_optional_driver_wheels.py` for the data extension split and core-plus-driver smoke contract (`#552`)
- [ ] `"ch12:t04"` — Add core-wheel AST and subprocess import boundary tests in `test_import_boundaries.py` (`#552`)
- [ ] `"ch12:t05"` — Update Google Cloud auth, companion wheel count, Redis `6.2+` `XAUTOCLAIM`, and driver limitation chapters (`#529`)
- [ ] `"ch12:t06"` — Align object-storage multipart, SQLSpec `adk`/`0.76.2`, and framework `vite`/`BundlerVitePlugin` limitation chapters (`#529`)
- [ ] `"ch12:t07"` — Sync workflow, gRPC/APEX/broker, and TypeScript client limitation chapters against `ch02`–`ch11` (`#529`)
- [ ] `"ch12:t08"` — Update packaging knowledge chapters and `workflow.md` for `#552` and `ch03` (`#529`, `#552`)
- [ ] `"ch12:t10"` — Sync logging, dispatch logging, and MCP limitation chapters against `ch01`, `ch02`, and `ch10` (`#529`)
- [ ] `"ch12:t11"` — Sync Postgres, SQLite, and Rust driver crate limitation chapters against `ch04`–`ch07` and `ch09` (`#529`)
- [ ] `"ch12:t12"` — Sync BigQuery/Spanner (`Refs` `#486`/`#538` gRPC TLS gaps), Valkey, and SHM broker limitation chapters (`#529`)
- [ ] `"ch12:t13"` — Sync SQLAlchemy, Alchemy, and distributed queues/email knowledge chapters against `ch05`, `ch08`, and `ch09` (`#529`)
- [ ] `"ch12:t14"` — Sync plugin and server runtime limitation chapters against `ch08`, `ch09`, and `ch10` (`#529`)
- [ ] `"ch12:t09"` — Update `AGENTS.md` and `CHANGELOG.md` and run `bb okf validate --strict`, `make review-check`, and `make lint-all` (`#529`, `#552`)

### Chapter Verification Checkpoint

After `ch12:t09` finishes, run `make core-wheel-check`, `make server-wheel-check`, `make postgres-wheel-check`, `uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/build/packaging/test_extension_wheels.py src/py/tests/unit/db/test_optional_driver_wheels.py -q --tb=short`, `uv run --no-sync python tools/scripts/check_package_metadata.py`, `uv run --no-sync python tools/scripts/check_extras.py`, `make review-check`, `bb okf validate --strict --json`, and `make lint-all`.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch12-packaging-and-docs` is fully planned (`status: draft`, `state: planned`, `planning_status: complete`) with 14 tasks (`ch12:t01` through `ch12:t14`, finalizing at `ch12:t09`) covering `#552` and `#529`. Execution starts at `"ch12:t01"` once `ch01` through `ch11` are complete.
