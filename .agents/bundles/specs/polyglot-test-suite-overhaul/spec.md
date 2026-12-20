---
type: Spec
flow_id: polyglot-test-suite-overhaul
title: "Polyglot Test Suite Overhaul: Coverage, Isolation, and Maintainability"
description: "Four-chapter overhaul of Python, Rust, and TypeScript test suites delivering higher line and branch coverage, full pytest-xdist parallelization, 71-to-17 Cargo integration binary consolidation, and 30-40% less sprawl and duplication."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
has_chapters: true
chapters:
  - ch01-fixtures-and-test-doubles
  - ch02-xdist-isolation-and-runners
  - ch03-rust-binary-consolidation
  - ch04-contracts-monoliths-and-coverage
current_chapter: null
current_task: null
parent_flow: null
chapter_id: null
planning_status: complete
depends_on_chapters: []
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
last_verified_checkpoint: 1a878142
last_reviewed_chapter: ch04-contracts-monoliths-and-coverage
last_reviewed_commit: 1a878142
research:
  - research/polyglot-test-suite-overhaul_20261219.md
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:45:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: test-audit
    resource: research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: root-conftest
    resource: repo:src/py/tests/conftest.py
    title: "Root pytest configuration eagerly loading 22 pytest_databases plugins"
  - id: unit-conftest
    resource: repo:src/py/tests/unit/conftest.py
    title: "Unit conftest embedding 601-LOC Resp3FakeServer"
  - id: int-conftest
    resource: repo:src/py/tests/integration/conftest.py
    title: "Integration ConformanceGate and Docker service isolation fixtures"
  - id: pyproject-cov
    resource: repo:pyproject.toml
    title: "Python coverage configuration missing branch tracking"
  - id: makefile
    resource: repo:Makefile
    title: "Local rs-test, py-test, coverage, and per-engine test targets"
  - id: ci-yml
    resource: repo:.github/workflows/ci.yml
    title: "CI nextest and serial integration test configuration"
  - id: sqlspec-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/_doubles.py
    title: "Core SQLSpec test doubles"
  - id: sqlspec-contract
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::AdapterContractCase
    title: "Data-driven SQLSpec adapter contract harness"
  - id: rs-db-cargo
    resource: repo:src/rs/vertebra-db/Cargo.toml
    title: "Feature-gated vertebra-db Cargo integration binaries"
  - id: ts-pkg
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript Vitest scripts without coverage configuration"
tags:
  - testing
  - coverage
  - pytest
  - rust
  - vitest
  - maintainability
---

# Polyglot Test Suite Overhaul: Coverage, Isolation, and Maintainability

<!-- truth: start -->
- **Flow ID**: `polyglot-test-suite-overhaul` (`has_chapters: true`, 4 chapters, `plan_commit: f9db7db3`).
- **Branch & worktree**: Planned on worktree branch `feat/polyglot-test-suite-overhaul` from `f9db7db3`, independent of `repo-wide-performance-and-debloat`.
- **Baseline**: `~601,750+` test LOC (`418,380` Python across 634 files; `82,622` Rust integration LOC across **71 Cargo binaries** in 17 crates + `~85,159` inline `#[cfg(test)]`; `15,596` TS across 32 files) with **0% branch, Rust, or TS coverage gates**.
- **Goals**: Cut **30%–40% test LOC** without losing behavioral assertions, isolate **22 Docker plugins** out of root `conftest.py`, merge **71 -> 17 Cargo integration binaries** (`vertebra-postgres` `39 -> 1`), unblock full `pytest -n auto` parallelization across `integration/{db,extensions,embeddings}`, and enable ratcheted Python/Rust/TS line + branch coverage gates.
- **Chapter DAG**: `ch01` (fixtures & shared `_support/` doubles) unblocks `ch02` (`xdist` isolation & Makefile/CI runners) and `ch04` (SQLSpec contract matrices, sync/async parametrization, monolith splitting, and polyglot coverage gates); `ch03` (Rust `71 -> 17` binary consolidation + `vertebra-test-support`) runs in parallel with `ch01`/`ch02`, while `ch04:t10` and `ch04:t11` explicitly depend on `ch03:t06` to serialize `Makefile` coverage and final OKF/docs sync.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Vertebra's test suites grew to `~601,750` LOC across Python, Rust, and TypeScript with substantial duplication (`18,040 LOC` of Python doubles across 20 `*_doubles.py` files and 476 inline fakes, `7,283 LOC` across 8 duplicated Rust `broker_pinning_tests.rs` files, 25 >2,000-LOC Python monoliths, 34 tiny 1–3 test unit files), slow developer feedback loops (22 Docker plugins eagerly loaded in root `conftest.py`, 71 separate Cargo integration test links, serial integration lanes), and major coverage gaps (0% branch tracking, 0% Rust/TS gates, low coverage in `build/`, `sqlspec` events/litestar, `mcp/proxy.py`, `queues/backends/`, and `postgres/arrow.py`)[^test-audit].

Objectives:
1. Eliminate heavy startup drag and double sprawl through protocol-verified `src/py/tests/_support/` helpers and integration-only plugin loading.
2. Unblock full `pytest -n auto` parallelization across unit and live integration suites and unify uneven `Makefile` engine test targets.
3. Consolidate 71 Cargo integration binaries into 17 (`vertebra-postgres` `39 -> 1`), introduce `vertebra-test-support`, and align local `rs-test` with `cargo nextest`.
4. Consolidate SQLSpec and core test matrices (sync/async parametrization, monolith splits), enforce polyglot line and branch coverage gates, and close verified blind spots.

### 1.2 Upstream Execution Baseline

- **Base commit**: `f9db7db3` (`chore/post-merge-spec-and-knowledge-sync`).
- **Sibling PR coordination**: Rebase atop `refactor/relocate-native-extensions-and-pyprojects` before editing `test_freethreaded_gil.py`, `test_optional_driver_wheels.py`, or `Makefile` stubtest module lists.

### 1.3 Code Analysis & Interface Summary

| Area | Key Files Examined | Public Interface & Category | Affected Docs / OKF Chapters |
|---|---|---|---|
| Python Fixtures & Doubles | `src/py/tests/conftest.py`, `unit/conftest.py`, `unit/extensions/sqlspec/_doubles.py`, `adapters/_doubles.py` | Internal test harness & fixtures | `knowledge/testing/polyglot-test-matrix.md` |
| xdist Isolation & Runners | `src/py/tests/integration/conftest.py`, `integration/db/test_{driver_conformance,oracle,mssql,mysql,db2,sybase}_*.py`, `integration/extensions/test_{django_mssql,db2_sybase,multiprocess_pool}*.py`, `Makefile`, `.github/workflows/ci.yml` | Test runner & CI contract | `knowledge/workflow.md`, `knowledge/testing/polyglot-test-matrix.md` |
| Rust Integration Binaries | `src/rs/vertebra-{postgres,databricks,db,core,http,db2,mssql,mysql,sqlite,sybase,valkey}/tests/` | Cargo workspace dev-dependencies & test targets | `knowledge/testing/polyglot-test-matrix.md` |
| Contracts, Monoliths & Coverage | `unit/extensions/sqlspec/adapters/test_adapter_contract.py`, top >2,300-LOC monoliths, `pyproject.toml`, `src/ts/vertebra-client/package.json` | Coverage gates (`pytest-cov`, `cargo llvm-cov`, `@vitest/coverage-v8`) | `knowledge/testing/polyglot-test-matrix.md`, `knowledge/testing/agentic-review.md` |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- Knowledge: `knowledge/testing/polyglot-test-matrix.md`, `knowledge/testing/agentic-review.md`, `knowledge/workflow.md`.
- Domain skills: `review-tests`, `tests-specialist`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R1 — Fixture Isolation & Unified `_support/` Test Doubles (`ch01`)**: Remove all 22 `pytest_databases` plugin entries from root `src/py/tests/conftest.py::_CANDIDATE_DB_PLUGINS` and `pytest_plugins`[^root-conftest] and register them dynamically inside `src/py/tests/integration/conftest.py::pytest_configure` via `config.pluginmanager.import_plugin` (respecting pytest 9.2's restriction on non-top-level `pytest_plugins` during full-tree runs)[^int-conftest]; extract 601-LOC `Resp3FakeServer` from `src/py/tests/unit/conftest.py`[^unit-conftest] to opt-in `tests/_support/resp_server.py`; consolidate the 20 `*_doubles.py` modules (including `unit/extensions/sqlspec/_doubles.py`[^sqlspec-doubles]) and inline SQLSpec/DB/broker/HTTP/storage/WASM fakes into protocol-verified `src/py/tests/_support/{sql,broker,http,storage,wasm}.py` plus `src/py/tests/_support/sql_adapters/{bigquery,mssql,mysql,oracle,spanner}.py` for vendor wire simulators.
- **R2 — Full `pytest -n auto` Isolation & Metadata-Driven Runners (`ch02`)**: Fix `ConformanceGate` controller aggregation via `pytest_runtest_logreport` in `integration/conftest.py`[^int-conftest]; add per-worker schema/table-prefix fixtures for the 11 non-Postgres Docker services; remove hardcoded table/queue/bind-key collisions across all 9 flagged integration files; replace direct `os.environ`/`os.chdir()` mutations and global `django.setup()` calls in unit tests; mirror `ci.yml` 2-stage parallel execution in `Makefile` `py-test`[^makefile][^ci-yml]; collapse 12 duplicated `<engine>-test` Makefile recipes (including fixing `postgres-test` 0 Python tests and adding `bigquery`/`spanner`/`datafusion`) into one metadata-driven `%-test` rule.
- **R3 — Rust Integration Binary Consolidation & `vertebra-test-support` (`ch03`)**: Merge 71 Cargo integration binaries into 17 (`vertebra-postgres` `39 -> 1`, `vertebra-databricks` `5 -> 1`, `vertebra-db` `5 -> 1`[^rs-db-cargo], 8 two-binary crates `16 -> 8`); create `src/rs/vertebra-test-support` dev-dependency crate sharing wire frame builders, loopback servers, `proptest` generators, and a generic broker-pinning conformance macro collapsing 7,283 LOC across 8 `broker_pinning_tests.rs` files; auto-detect `cargo nextest` in local `Makefile` `rs-test`[^makefile].
- **R4 — Contract Matrices, Monolith Splits, Polyglot Coverage Gates & Blind-Spot Closure (`ch04`)**: Add shared sync/async `mode` fixture parametrization across core SQLSpec and adapter suites (re-exporting canonical `settle(mode, value)` and `enter_context(mode, cm)` from `tests._support`); fold 6 `adapters/test_*_events.py` files and repeated cross-adapter invariants into `AdapterContractCase`[^sqlspec-contract]; split the 6 largest >2,300-LOC monoliths and absorb all 34 verified tiny 1–3 test unit files into owning modules; enable `branch = true` + `parallel = true` with ratcheted `fail_under` in `pyproject.toml::[tool.coverage.run]` and `pyproject.toml::[tool.coverage.report]`[^pyproject-cov]; add `make rs-coverage` (`cargo llvm-cov`) and `make ts-coverage` (`vitest.config.ts` + `@vitest/coverage-v8` in `src/ts/vertebra-client/package.json`)[^ts-pkg]; add targeted behavioral tests closing lowest-coverage blind spots (`build/` including `packaging/standalone.py` and `codegen/watch.py`, `sqlspec` events/litestar, `mcp/proxy.py`, `queues/backends/{core,memory,resp,sql,sqlite,duckdb}.py`, `postgres/arrow.py`, restricted-SHM fallback) plus `hypothesis`/`proptest` equivalence tests.

### Shared Contracts & Interfaces

- **`src/py/tests/_support/` package**: Protocol-checked test doubles (`sql.py`, `broker.py`, `http.py`, `storage.py`, `wasm.py`, `resp_server.py`) with zero production imports outside public interfaces.
- **`worker_table_prefix(worker_id)` / `unique_table_name(prefix)` fixtures** (`src/py/tests/integration/conftest.py`): Deterministic xdist-safe naming helper isolating every live DB test table, index, and queue.
- **`vertebra-test-support` crate** (`src/rs/vertebra-test-support/`): Workspace dev-dependency only (`publish = false`, zero `pyproject.toml`, listed in `WORKSPACE_EXCLUDES`, excluded from all published wheels; kept in `[workspace] members` so `vertebra-core` sdist Cargo workspace resolution stays valid).
- **Polyglot coverage thresholds**: Python `>= 85%` line / `>= 75%` branch global (`>= 90%` on `extensions/sqlspec/driver/` and `native.py`); TypeScript `>= 85%` lines / `>= 80%` branches; Rust crate-level LCOV artifact via `make rs-coverage`.

### Non-Goals / Out-of-Scope

- No production feature or performance refactors (those belong to `repo-wide-performance-and-debloat`).
- No reduction in assertion strength: every consolidated or parametrized test must preserve or strengthen observable assertions and negative-path checks.

### Failure Modes / Invariants

- Never break `make db-conformance ENGINE=<engine>` zero-skip gating when migrating `ConformanceGate` to controller-side `pytest_runtest_logreport`.
- Never include `vertebra-test-support` binaries or `tests/_support/` in published wheels (`core-wheel-check`, `server-wheel-check`, companion wheel checks must stay green); keep `Makefile` edits hunk-disjoint across `ch02` (`py-test` / `%-test`), `ch03` (`WORKSPACE_EXCLUDES` / `rs-test`), and `ch04` (`coverage` / `rs-coverage` / `ts-coverage`).
- Never drop `#[cfg(feature = "...")]` guards when merging `vertebra-db` and `vertebra-mysql` integration binaries.

### Acceptance Scenarios

1. `uv run --no-sync pytest src/py/tests/unit -n auto -q` loads 0 `pytest_databases` plugins and passes deterministically.
2. `cargo test --workspace --no-run` compiles exactly 17 integration test binaries (down from 71).
3. `make coverage`, `make rs-coverage`, and `make ts-coverage` emit line + branch coverage reports and enforce configured thresholds.
4. `make postgres-test`, `make bigquery-test`, `make spanner-test`, and `make datafusion-test` execute Rust + stubtest + DB unit + SQLSpec adapter suites via the shared pattern rule.

### Alternatives Considered

1. **Keeping 71 separate Cargo binaries and relying only on `cargo nextest`**: Rejected because `nextest` parallelizes execution, not the 54 redundant link steps dominating compile latency.
2. **Folding test overhaul into `repo-wide-performance-and-debloat`**: Rejected to keep production perf diffs reviewable and bisectable.

## 3. Documentation & OKF Knowledge Plan

Tracking `[8/8 files documented]`:

- [x] `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` (`ch04:t11`) — Document integration-only Docker plugins, `tests/_support/`, xdist isolation, 17 Cargo binaries, `vertebra-test-support`, and polyglot coverage commands.
- [x] `.agents/bundles/knowledge/workflow.md` (`ch04:t11`) — Document unified `%-test` pattern rule, `make rs-coverage`, `make ts-coverage`, and auto-detected `cargo nextest`.
- [x] `.agents/bundles/knowledge/testing/agentic-review.md` (`ch04:t11`) — Document branch-coverage and test-strength expectations.
- [x] `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md` (`ch04:t11`) — Update retired `test_queue_backends_and_channels.py` citations to split `test_queue_backends_{sql,resp,shm_memory}.py` and `test_channels.py`.
- [x] `.agents/bundles/knowledge/domains/framework/live-state.md` (`ch04:t11`) — Update retired `unit/testing/test_client.py` citations to split `test_client_{http,realtime,di_overrides}.py`.
- [x] `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` (`ch04:t11`) — Replace retired `test_db_propagation.py` source, link, and footnote with `src/py/tests/unit/telemetry/test_otel.py`.
- [x] `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` (`ch04:t11`) — Update retired `adapters/{spanner,bigquery}/_doubles.py` prose paths to `src/py/tests/_support/sql_adapters/{spanner,bigquery}.py`.
- [x] `AGENTS.md` (`ch04:t11`) — Update Quick Verification Commands for `rs-coverage`, `ts-coverage`, and unified `<engine>-test`.

## 4. Requirement-to-Task Traceability Matrix

| Req | Owning Chapter | Verification Strategy |
|---|---|---|
| R1 | `ch01-fixtures-and-test-doubles` | `characterization` + `pytest src/py/tests/unit -n auto` |
| R2 | `ch02-xdist-isolation-and-runners` | `integration_acceptance` + `pytest -n auto` + `make <engine>-test` |
| R3 | `ch03-rust-binary-consolidation` | `static_validation` + `cargo test --workspace --no-run` + `make rs-test` |
| R4 | `ch04-contracts-monoliths-and-coverage` | `behavior_tdd` + `make coverage` + `make rs-coverage` + `make ts-coverage` |

## 5. Implementation Plan

- [x] [4f674f8e] `ch01-fixtures-and-test-doubles` — Move 22 Docker plugins to integration conftest, extract `Resp3FakeServer`, and unify `tests/_support/` protocol-verified doubles (`chapters/ch01-fixtures-and-test-doubles/spec.md`)
- [x] [7aabb8ff] `ch02-xdist-isolation-and-runners` — Fix `ConformanceGate` xdist aggregation, isolate integration tables/schemas and unit globals, and unify Makefile runners (`chapters/ch02-xdist-isolation-and-runners/spec.md`)
- [x] [35816640] `ch03-rust-binary-consolidation` — Merge 71 Cargo integration binaries into 17, create `vertebra-test-support` + generic broker pinning harness, and add `nextest` auto-detect (`chapters/ch03-rust-binary-consolidation/spec.md`)
- [x] [1a878142] `ch04-contracts-monoliths-and-coverage` — Parametrize sync/async & SQLSpec contracts, split monoliths, enable Python/Rust/TS line+branch coverage gates, and close low-coverage blind spots (`chapters/ch04-contracts-monoliths-and-coverage/spec.md`)

### Chapter Recovery Checkpoints (`< 60s` Fast Chapter Gate)

- `ch01`: `uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/_support && uv run --no-sync mypy src/py/tests/_support && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec -n auto -q --tb=short`
- `ch02`: `uv run --no-sync pytest src/py/tests/unit/extensions/broker src/py/tests/unit/extensions/django -n auto -q --tb=short`
- `ch03`: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db -p vertebra-postgres --no-run`
- `ch04`: `cd src/ts/vertebra-client && bun run test && cd ../../.. && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py -q --tb=short`

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`, `last_reviewed_chapter: ch04-contracts-monoliths-and-coverage`, `last_reviewed_commit: 1a878142`).
- **Completed chapters**: `4/4` (`ch01-fixtures-and-test-doubles`, `ch02-xdist-isolation-and-runners`, `ch03-rust-binary-consolidation`, `ch04-contracts-monoliths-and-coverage`).
- **Remaining Plan**: None — all 4 chapters and 35 tasks are completed and reviewed; ready for full release gate and archive.

[^test-audit]: `research/polyglot-test-suite-overhaul_20261219.md`
[^root-conftest]: `src/py/tests/conftest.py`
[^unit-conftest]: `src/py/tests/unit/conftest.py`
[^int-conftest]: `src/py/tests/integration/conftest.py`
[^pyproject-cov]: `pyproject.toml`
[^makefile]: `Makefile`
[^ci-yml]: `.github/workflows/ci.yml`
[^sqlspec-doubles]: `src/py/tests/unit/extensions/sqlspec/_doubles.py`
[^sqlspec-contract]: `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::AdapterContractCase`
[^rs-db-cargo]: `src/rs/vertebra-db/Cargo.toml`
[^ts-pkg]: `src/ts/vertebra-client/package.json`
