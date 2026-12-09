---
type: Spec
flow_id: v011-issues-naming-cleanup-perf
parent_flow: v011-issues-naming-cleanup-perf
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Dead Code Removal, Polyglot Anti-Slop, Test Hygiene & Workspace Sync"
description: "Remove 13 verified dead symbols, clean Python/Rust/TypeScript anti-slop and test hygiene issues, and fix .agents/ validation errors and 0.11.0 bundle drift."
status: stable
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-naming-sweep
  - ch02-auth-security-sqlspec
  - ch04-build-pipeline-and-webmcp
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch05-dead-code-deslop-and-hygiene
current_task: ch05-dead-code-deslop-and-hygiene:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-09T15:40:00Z"
tags:
  - deslop
  - dead-code
  - hygiene
  - testing
  - docs
  - rust
  - python
  - typescript
sources:
  - id: src-research
    resource: .agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md
    title: "Vertebra v0.11 research dossier"
  - id: src-root-spec
    resource: .agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md
    title: "Root v0.11 specification"
  - id: src-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Vertebra Product and Engineering Guidelines"
  - id: src-tech-stack
    resource: .agents/bundles/product/tech-stack.md
    title: "Vertebra Technology Stack"
  - id: src-workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Project Workflow"
  - id: src-validator
    resource: tools/scripts/review_setup/validator.py
    title: "Review setup structural validator"
  - id: src-areas
    resource: .agents/skills/review-core/references/areas.toml
    title: "Review capability area manifest"
  - id: src-suppressions
    resource: .agents/skills/review-core/references/false-positive-suppressions.md
    title: "False-positive suppression catalog"
  - id: src-packaging-pgo
    resource: .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
    title: "Packaging, wheel matrix, and PGO knowledge chapter"
  - id: src-http-modules
    resource: .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
    title: "Protocol and offload modules knowledge chapter"
---

# Chapter 05: Dead Code Removal, Polyglot Anti-Slop, Test Hygiene & Workspace Sync

<!-- truth: start -->
- Removes 13 verified dead symbols across Python (`sessions.py`, `onefile.py`) and 8 Rust crates while keeping `src/py/vertebra/server/_webtransport.py` intact.
- Converts 4 internal `@dataclass` value objects to frozen `msgspec.Struct`, while leaving `AsyncAlchemyConfig` and `SyncAlchemyConfig` as `@dataclass`.
- Replaces internal `getattr` probing with capability protocols or direct attributes in `QueueService`, `sqlspec/_driver/base.py`, and `_BaseProxyConfig`, and folds single-class private helpers onto owning classes.
- Replaces production `.unwrap()` and `.expect()` calls in `vertebra-http/src/{main,hmr}.rs` and `vertebra-databricks/src/arrow_rows.rs` with typed error propagation or infallible constructors.
- Guards all 8 TypeScript `console.log` calls in `hmr/index.ts` and `vite/index.ts` behind explicit `debug?: boolean` options and syncs `_js/bundle/` via `make ts-build`.
- Replaces hollow mocks and private test hooks in `test_watch.py`, `test_autowire.py`, and `test_queues.py`, and converts literal `for`-loop test cases to `@pytest.mark.parametrize` across A2A and MCP suites.
- Fixes all 32 `.agents/agents/*.md` validation errors, resolves the `GITAI_FP_SEQUENCE` warning while keeping `make review-check` green, and refreshes `tech-stack.md`, `workflow.md`, `packaging-and-pgo.md`, and `protocol-and-offload-modules.md`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Maintainers and contributors get a leaner codebase free of dead helpers, redundant attribute probes, panicking production paths, noisy browser logs, fragile test mocks, and broken `.agents/` metadata. This chapter owns `REQ-13`, `REQ-14`, and `REQ-15` from the root specification [^src-root-spec] using file seams verified in the research dossier [^src-research].

This chapter executes in Step 3 after `ch01-naming-sweep`, `ch02-auth-security-sqlspec`, and `ch04-build-pipeline-and-webmcp`. Upstream edits settle final domain names (`SharedQueueBackend`, `SharedExecutionBackend`, `SharedQueue`, `SyncBrokerTransport`, `AsyncBrokerTransport`, `AsyncAlchemyConfig`, `SyncAlchemyConfig`) [^src-guidelines], `sqlspec/plugin.py` and `test_driver.py` (`ch02`), and TypeScript SDK builds (`ch04`). Two dossier symbol names were refined after reading live source: `src/rs/vertebra-databricks/src/thrift_proto.rs` defines `write_set_begin` on `BinaryWriter` and `read_set_begin` on `BinaryReader`, and `src/rs/vertebra-db2/src/streaming.rs` defines `with_columns` on `UpstreamRowStream`.

## 2. Requirements, Concrete Contracts & Architecture

### Delivered Requirements

- **REQ-13 (Verified Dead Code Removal — `t01`–`t04`)**: Delete 13 unused symbols with zero callers while keeping `src/py/vertebra/server/_webtransport.py` untouched. Clean up newly unused imports in touched Rust modules so Clippy passes under `-D warnings`.
- **REQ-14 (Polyglot Anti-Slop & Test Hygiene — `t05`–`t14`)**:
  - Convert `HostBindingSpec`, `ReturningStatement`, `WriteThenSelectStatements`, and `WriteStatement` to frozen `msgspec.Struct` (`t05`).
  - Replace internal `getattr` probing in `QueueService` using `QueueIdentityCapable`, `QueueControlCapable`, `QueueIntrospectionCapable`, and `QueuePurgeCapable`, and fold its 3 single-class helpers (`t06`).
  - Remove internal `getattr` probing on `SQL.statement_config` and `_BaseProxyConfig._replica_groups` in SQLSpec modules, and fold single-class helpers onto `BaseSyncDriver` while keeping cross-module `_arrow_cursor_to_pyarrow` at module level (`t07`).
  - Fold single-class private helpers onto `A2ARequestHandler` and `A2AService` below public methods and update direct test references including `test_wire.py` (`t08`).
  - Replace production `.expect()` and `.unwrap()` calls in `vertebra-http/src/{main,hmr}.rs` (`t09`) and all 51 production `.expect()` calls in `vertebra-databricks/src/arrow_rows.rs` (`t10`) with typed errors or infallible response construction.
  - Guard all 8 `console.log` calls in `src/ts/vertebra-client/src/{hmr,vite}/index.ts` behind `debug?: boolean` and run `make ts-build` to keep `src/py/vertebra/server/_js/bundle/` synced (`t11`).
  - Replace hollow `MagicMock`/`AsyncMock` objects and private `_broadcast`/`_send_to_clients` hooks with concrete stubs and public seams in `test_watch.py`, `extensions/litestar/test_autowire.py`, and `extensions/litestar/test_queues.py` (`t12`).
  - Convert literal `for`-loop test cases into `@pytest.mark.parametrize` across `test_a2a_http_bindings.py`, `a2a/test_routes.py` (`t13`), `mcp/test_skills.py`, `mcp/test_tasks.py`, and `a2a/test_tasks.py` (`t14`).
- **REQ-15 (Workspace `.agents/` Validation & Doc Drift Sync — `t15`–`t17`)**:
  - Remove `code_search` from `.agents/skills/review-core/references/areas.toml` [^src-areas] and all 16 `.agents/agents/*.md` files, and convert all `##` subheadings in `.agents/agents/*.md` to `#` H1 headings (`t15`).
  - Renumber the 13 entries in `.agents/skills/review-core/references/false-positive-suppressions.md` [^src-suppressions] globally sequentially (`FP-RT-01`..`FP-RT-03`, `FP-HTTP-04`, `FP-FFI-05`..`FP-FFI-06`, `FP-PY-07`..`FP-PY-09`, `FP-PERF-10`, `FP-TS-11`, `FP-TEST-12`, `FP-DOC-13`) and update matching `review-*/SKILL.md` indexes and `.agents/skills/index.md` (`t16`).
  - Refresh `.agents/bundles/product/tech-stack.md` [^src-tech-stack], `.agents/bundles/knowledge/workflow.md` [^src-workflow], `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` [^src-packaging-pgo], and `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md` [^src-http-modules] (`t17`).

### Non-Goals / Out-of-Scope

- Do not delete or alter `src/py/vertebra/server/_webtransport.py`.
- Do not convert `AsyncAlchemyConfig` or `SyncAlchemyConfig` away from `@dataclass`.
- Do not fold shared multi-caller helpers (`_arrow_cursor_to_pyarrow`, `_part_to_wire`, `_artifact_to_wire`, `_status_to_wire`, `_task_to_wire`, `_service_errors`, `_media_types`, `_effective_capabilities`).
- Do not edit `src/ts/vertebra-client/src/index.ts` or add speculative `logger` callbacks in `t11`.
- Do not edit `create_sqlspec_plugin` in `src/py/vertebra/extensions/sqlspec/plugin.py` (lines 577–622), which belongs to `ch02-auth-security-sqlspec`.

### Failure Modes / Invariants

- **Cross-chapter serialization**: Executing in Step 3 after `ch02-auth-security-sqlspec` and `ch04-build-pipeline-and-webmcp` serializes edits to `src/py/vertebra/extensions/sqlspec/plugin.py`, `src/py/tests/unit/extensions/sqlspec/test_driver.py`, and `make ts-build` (`src/py/vertebra/server/_js/bundle/`). Task `t07` edits only `_BaseProxyConfig` (lines 82–256) in `plugin.py`.
- **Atomic validator parity**: `tools/scripts/review_setup/validator.py` [^src-validator] checks `areas.toml` against all 16 agent files (`t15`) and checks `false-positive-suppressions.md` against all 8 review skills (`t16`). Keeping `t15` and `t16` atomic prevents transient validation failures.
- **No inline `#` comments in Python**: Every edited Python source and test file keeps zero inline `#` comments per repository rules [^src-guidelines].
- **SHM isolation during Rust tests**: Run targeted `cargo test -p <crate>` commands instead of `make rs-test` so concurrent workers do not unlink `/dev/shm/*vertebra*` segments [^src-workflow].
- **Polyglot rebuild after Rust edits**: Rebuild touched PyO3 extensions (`core`, `databricks`, `db2`, `mssql`, `mongodb`, `sybase`, `redis`, `valkey`) via `make dev-ext` after Rust dead-code or error-handling edits before running `pytest` or `stubtest`.

## 3. Documentation & OKF Knowledge Plan

- Task `t15` updates `.agents/skills/review-core/references/areas.toml` [^src-areas] and all 16 `.agents/agents/*.md` subagent definitions so both `bb validate --workspace . --json` and `make review-check` exit `0`.
- Task `t16` updates `.agents/skills/review-core/references/false-positive-suppressions.md` [^src-suppressions], 7 `review-*/SKILL.md` files, and `.agents/skills/index.md` to clear `GITAI_FP_SEQUENCE` while keeping bidirectional `FP-*` parity green.
- Task `t17` updates `tech-stack.md` [^src-tech-stack] and `workflow.md` [^src-workflow] to `0.11.0`, 21 workspace crates, 17 PyO3 extensions, and 16 companion wheels. It also updates `packaging-and-pgo.md` [^src-packaging-pgo] (`ONEFILE_TRAILER_STRUCT` -> `TRAILER_STRUCT`, `0.11.0`, 16 companions) and `protocol-and-offload-modules.md` [^src-http-modules] (removing `handle_h3_request`).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task(s) | Scope Summary | Primary Seam(s) | Verification Strategy |
| :--- | :--- | :--- | :--- | :--- |
| `REQ-13` | `t01` | Delete Python `_verify_cookie` and `ONEFILE_TRAILER_STRUCT` alias; preserve `_webtransport.py` | `framework/sessions.py`, `build/packaging/onefile.py` | `characterization` |
| `REQ-13` | `t02` | Delete Rust `db_exception_types`, `build_script_exec_args`, and `handle_h3_request` | `vertebra-py/src/errors.rs`, `vertebra-resp/src/py_commands.rs`, `vertebra-http/src/http3.rs` | `static_validation` |
| `REQ-13` | `t03` | Delete Rust `write_set_begin`, `read_set_begin`, `with_columns`, and `bulk_load_batches` | `vertebra-databricks/src/thrift_proto.rs`, `vertebra-db2/src/streaming.rs`, `vertebra-mssql/src/transport.rs` | `static_validation` |
| `REQ-13` | `t04` | Delete Rust `raw_bson_ref_to_py`, `bson_to_py`, `open_sybase_shm_writer`, and `packet_stream_mut` | `vertebra-mongodb/src/bson_decode.rs`, `vertebra-sybase/src/{arrow_export,tds/tokens}.rs` | `static_validation` |
| `REQ-14` | `t05` | Convert 4 internal `@dataclass` value objects to frozen `msgspec.Struct` | `extensions/_web/host_bind.py`, `extensions/sqlspec/_adk/_exec.py` | `characterization` |
| `REQ-14` | `t06` | Replace `QueueService` `getattr` probes with capability protocols and fold 3 helpers | `framework/queues/service.py` | `characterization` |
| `REQ-14` | `t07` | Remove SQLSpec internal `getattr` probing and fold `BaseSyncDriver` single-class helpers | `extensions/sqlspec/_driver/base.py`, `extensions/sqlspec/plugin.py` | `characterization` |
| `REQ-14` | `t08` | Fold single-class private helpers onto `A2ARequestHandler` and `A2AService` | `agent/a2a/sdk.py`, `agent/a2a/service.py` | `characterization` |
| `REQ-14` | `t09` | Replace production `.expect()` and `.unwrap()` calls in `vertebra-http` | `vertebra-http/src/main.rs`, `vertebra-http/src/hmr.rs` | `static_validation` |
| `REQ-14` | `t10` | Replace all 51 production `.expect()` calls in `vertebra-databricks` Arrow decoding | `vertebra-databricks/src/arrow_rows.rs` | `behavior_tdd` |
| `REQ-14` | `t11` | Guard 8 `console.log` calls in TypeScript HMR and Vite modules behind `debug?: boolean` and sync bundle | `src/ts/vertebra-client/src/{hmr/index,vite/index}.ts` | `behavior_tdd` |
| `REQ-14` | `t12` | Replace hollow mocks and private hooks in watch, autowire, and queues tests | `test_watch.py`, `litestar/test_autowire.py`, `litestar/test_queues.py` | `characterization` |
| `REQ-14` | `t13` | Convert literal `for`-loop tests to `@pytest.mark.parametrize` in A2A HTTP/route suites | `test_a2a_http_bindings.py`, `a2a/test_routes.py` | `characterization` |
| `REQ-14` | `t14` | Convert literal `for`-loop tests to `@pytest.mark.parametrize` in MCP/A2A skill/task suites | `mcp/test_skills.py`, `mcp/test_tasks.py`, `a2a/test_tasks.py` | `characterization` |
| `REQ-15` | `t15` | Fix all 32 `.agents/agents/*.md` errors and remove `code_search` from `areas.toml` | `.agents/skills/review-core/references/areas.toml`, `.agents/agents/*.md` | `static_validation` |
| `REQ-15` | `t16` | Renumber `FP-*` catalog sequentially and sync all `review-*/SKILL.md` indexes | `false-positive-suppressions.md`, `review-*/SKILL.md`, `.agents/skills/index.md` | `documentation_validation` |
| `REQ-15` | `t17` | Refresh `tech-stack.md`, `workflow.md`, `packaging-and-pgo.md`, and `protocol-and-offload-modules.md` | `.agents/bundles/{product/tech-stack,knowledge/workflow,knowledge/domains/frontend/packaging-and-pgo,knowledge/architecture/http/protocol-and-offload-modules}.md` | `documentation_validation` |

## 5. Implementation Plan

### Execution Steps

1. **Step 1 (Parallel independent tasks)**: `t01` through `t12`, `t14`, and `t15` own separate files and run concurrently across workers.
2. **Step 2 (Dependent follow-ups)**: `t13` runs after `t08` on `src/py/tests/unit/agent/a2a/test_routes.py`. Task `t16` runs after `t15` so `bb validate --workspace . --json` confirms zero errors and zero warnings. Task `t17` runs after `t01` and `t02` so knowledge chapters reflect deleted symbols.

### Task Checklist

- [ ] t01 — Remove verified Python dead code in sessions and onefile packaging (tasks/t01-remove-python-dead-code.md)
- [ ] t02 — Remove verified Rust dead code in vertebra-py, vertebra-resp, and vertebra-http (tasks/t02-remove-rust-core-http-resp-dead-code.md)
- [ ] t03 — Remove verified Rust dead code in databricks, db2, and mssql crates (tasks/t03-remove-rust-databricks-db2-mssql-dead-code.md)
- [ ] t04 — Remove verified Rust dead code in mongodb and sybase crates (tasks/t04-remove-rust-mongodb-sybase-dead-code.md)
- [ ] t05 — Convert internal dataclass value objects to frozen msgspec Structs (tasks/t05-convert-internal-dataclasses-to-structs.md)
- [ ] t06 — Replace QueueService getattr probes with capability protocols and fold helpers (tasks/t06-deslop-queue-service-protocols-and-helpers.md)
- [ ] t07 — Remove internal getattr probing and fold helpers in SQLSpec driver and proxy config (tasks/t07-deslop-sqlspec-driver-and-proxy-probing.md)
- [ ] t08 — Fold single-class private helpers onto A2ARequestHandler and A2AService (tasks/t08-fold-a2a-single-class-helpers.md)
- [ ] t09 — Replace production expect and unwrap calls in vertebra-http main and hmr (tasks/t09-replace-vertebra-http-unwraps-with-errors.md)
- [ ] t10 — Replace production expect calls in vertebra-databricks arrow_rows (tasks/t10-replace-databricks-arrow-expects-with-errors.md)
- [ ] t11 — Guard TypeScript HMR and Vite console logs behind debug option and sync bundle (tasks/t11-guard-ts-hmr-and-vite-console-logs.md)
- [ ] t12 — Replace hollow mocks and private test hooks in watch, autowire, and queues tests (tasks/t12-replace-hollow-mocks-in-watch-autowire-queues-tests.md)
- [ ] t13 — Convert literal for-loop tests to parametrize in A2A HTTP and route suites (tasks/t13-parametrize-a2a-http-and-route-loop-tests.md)
- [ ] t14 — Convert literal for-loop tests to parametrize in MCP and A2A skill and task suites (tasks/t14-parametrize-mcp-and-a2a-skill-task-loop-tests.md)
- [ ] t15 — Fix all 32 agent validation errors and remove code_search from areas.toml (tasks/t15-fix-agents-tools-headings-and-areas-manifest.md)
- [ ] t16 — Renumber FP suppression catalog sequentially and sync review skill indexes (tasks/t16-renumber-fp-suppressions-and-skill-indexes.md)
- [ ] t17 — Refresh tech-stack, workflow, packaging, and HTTP offload bundle docs (tasks/t17-refresh-v011-tech-stack-and-workflow-docs.md)

### Chapter Verification Commands

Rebuild touched PyO3 extensions after Rust tasks finish:

```bash
for ext in core databricks db2 mssql mongodb sybase redis valkey; do make dev-ext EXT="$ext"; done
```

Run static checks, workspace validation, and focused polyglot suites:

```bash
make lint-all && make review-check && bb validate --workspace . --json
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py -p vertebra-resp -p vertebra-http -p vertebra-databricks -p vertebra-db2 -p vertebra-mssql -p vertebra-mongodb -p vertebra-sybase --features vertebra-resp/pyo3,vertebra-http/tls,vertebra-http/http3,vertebra-http/compression -q
uv run --no-sync pytest src/py/tests/unit/framework/test_server_side_sessions.py src/py/tests/unit/build/packaging/test_onefile.py src/py/tests/unit/build/codegen/test_watch.py src/py/tests/unit/extensions/alchemy/test_exports.py src/py/tests/unit/extensions/litestar/test_autowire.py src/py/tests/unit/extensions/litestar/test_queues.py src/py/tests/unit/extensions/sqlspec/test_adk.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_proxy.py src/py/tests/unit/framework/test_queue_task_api_and_di.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/a2a/ src/py/tests/unit/agent/mcp/test_skills.py src/py/tests/unit/agent/mcp/test_tasks.py src/py/tests/unit/tools/test_review_setup.py -q --tb=short
make ts-build && make ts-test
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter state**: `status: draft`, `state: planned`, `planning_status: complete`, `plan_revision: 1`, `plan_commit: 13bb251`.
- **Completed tasks**: `0` of `17`.
- **Remaining tasks**: `t01` through `t17`.
- **Next step**: Complete upstream chapters `ch01-naming-sweep`, `ch02-auth-security-sqlspec`, and `ch04-build-pipeline-and-webmcp`, then execute Step 1 tasks (`t01`–`t12`, `t14`, `t15`) in parallel followed by `t13`, `t16`, and `t17`.

[^src-research]: `.agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md` — Vertebra v0.11 research dossier.
[^src-root-spec]: `.agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md` — Root v0.11 specification.
[^src-guidelines]: `.agents/bundles/product/product-guidelines.md` — Vertebra Product and Engineering Guidelines.
[^src-tech-stack]: `.agents/bundles/product/tech-stack.md` — Vertebra Technology Stack.
[^src-workflow]: `.agents/bundles/knowledge/workflow.md` — Project Workflow.
[^src-validator]: `tools/scripts/review_setup/validator.py` — Review setup structural validator.
[^src-areas]: `.agents/skills/review-core/references/areas.toml` — Review capability area manifest.
[^src-suppressions]: `.agents/skills/review-core/references/false-positive-suppressions.md` — False-positive suppression catalog.
[^src-packaging-pgo]: `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` — Packaging, wheel matrix, and PGO knowledge chapter.
[^src-http-modules]: `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md` — Protocol and offload modules knowledge chapter.
