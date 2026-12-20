---
type: Spec
parent_flow: polyglot-test-suite-overhaul
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Chapter 04: Contract Matrices, Monolith Splits, and Polyglot Coverage"
description: "Parametrize sync/async and SQLSpec adapter contracts, split >2,300-LOC monoliths and tiny test files, enforce Python/Rust/TS line and branch coverage gates, and close verified blind spots."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch01-fixtures-and-test-doubles
  - ch02-xdist-isolation-and-runners
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: 1a878142
last_reviewed_commit: 1a878142
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: root-spec
    resource: ../../spec.md
    title: "Root specification for polyglot-test-suite-overhaul"
  - id: test-audit
    resource: ../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: sqlspec-contract
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::AdapterContractCase
    title: "Data-driven SQLSpec adapter contract harness"
  - id: sqlspec-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/_doubles.py
    title: "Core SQLSpec unit test doubles"
  - id: sqlspec-adapter-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py
    title: "SQLSpec adapter unit test doubles"
  - id: monolith-queues
    resource: repo:src/py/tests/unit/framework/test_queue_backends_and_channels.py
    title: "Queue backends and channels unit test monolith"
  - id: monolith-client
    resource: repo:src/py/tests/unit/testing/test_client.py
    title: "Testing client unit test monolith"
  - id: monolith-oracle
    resource: repo:src/py/tests/unit/db/adapters/oracle/test_driver.py
    title: "Oracle driver unit test monolith"
  - id: monolith-fastapi
    resource: repo:src/py/tests/unit/extensions/fastapi/test_plugin.py
    title: "FastAPI plugin unit test monolith"
  - id: pyproject-cov
    resource: repo:pyproject.toml
    title: "Python pytest and coverage configuration"
  - id: makefile
    resource: repo:Makefile
    title: "Workspace coverage and test targets"
  - id: ci-yml
    resource: repo:.github/workflows/ci.yml
    title: "CI matrix, coverage, and benchmark workflows"
  - id: ts-pkg
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript client Vitest scripts and devDependencies"
  - id: agents-md
    resource: repo:AGENTS.md
    title: "Repository agent instructions and quick verification commands"
tags:
  - testing
  - coverage
  - sqlspec
  - pytest
  - vitest
  - rust
  - maintainability
---

# Chapter 04: Contract Matrices, Monolith Splits, and Polyglot Coverage

<!-- truth: start -->
- **Chapter ID**: `ch04-contracts-monoliths-and-coverage` (parent `polyglot-test-suite-overhaul`, `plan_commit: f9db7db3`).
- **Dependencies**: Depends on `ch01-fixtures-and-test-doubles` (`tests/_support/` doubles) and `ch02-xdist-isolation-and-runners` (xdist isolation and unified `Makefile` runners); `ch04:t10` and `ch04:t11` also depend on `"ch03:t06"` to serialize `Makefile` coverage and final OKF/docs updates after Rust binary consolidation completes.
- **Contract & monolith scope**: Parametrize sync/async `mode` across SQLSpec core and 12 adapter suites (re-exporting canonical `settle(mode, value)` and `enter_context(mode, cm)` from `tests._support`), fold 6 `*_events.py` files (`2,126 LOC`) and repeated invariants into `AdapterContractCase` (`-4,000` to `-6,000 LOC`), split top `>2,300`-LOC monoliths, and absorb all 34 verified tiny 1–3 test unit files (`5,648 LOC`).
- **Coverage & verification scope**: Enable Python `branch = true` + `parallel = true` + ratcheted `fail_under`, add `hypothesis` to `[dependency-groups].test-core` (composed into `test`) + `uv.lock`, add `make rs-coverage` (`cargo llvm-cov --workspace --lcov`), add `vitest.config.ts` + `@vitest/coverage-v8` + `biome.json` `!**/coverage` + `make ts-coverage`, close verified low-coverage blind spots, add `hypothesis`/`proptest` equivalence tests and a SQLSpec microbenchmark gate, and sync 8 OKF knowledge/doc targets (`polyglot-test-matrix.md`, `workflow.md`, `agentic-review.md`, `distributed-queues-and-email.md`, `live-state.md`, `logging-tracing-and-genai.md`, `database-driver-limitations.md`, `AGENTS.md`).
- **Execution plan**: 11 compact tasks (`ch04:t01`–`ch04:t11`) with disjoint concurrent write sets (sequential `pyproject.toml` edits serialized via `t10` depending on `t09`); critical path `t01 -> t02 -> t05/t07 -> t10 -> t11`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Vertebra's test suites duplicate sync/async logic across SQLSpec core and 12 adapter suites, spread `2,126 LOC` across six standalone `*_events.py` files, and concentrate logic inside `>2,300`-LOC monoliths alongside 34 tiny 1–3 test unit files (`5,648 LOC`)[^root-spec][^test-audit]. Coverage enforcement currently omits Python branch tracking (`pyproject.toml::[tool.coverage.run]`), Rust crate coverage, and TypeScript coverage while leaving verified blind spots in `build/` (including `packaging/standalone.py` and `codegen/watch.py`), `sqlspec`, `agent/mcp/proxy.py`, `framework/queues/backends/` (`core.py`, `memory.py`, `resp.py`, `sql.py`, `sqlite.py`, `duckdb.py`), `db/adapters/postgres/arrow.py`, and restricted-SHM / broker fallback paths[^pyproject-cov][^ts-pkg][^test-audit].

Chapter objectives:

1. Introduce a shared sync/async `mode` fixture in `unit/extensions/sqlspec/conftest.py` (re-exporting canonical `settle(mode, value)` and `enter_context(mode, cm)` from `tests._support`) across SQLSpec core and adapter tests, folding six `*_events.py` files and repeated cross-adapter invariants into `AdapterContractCase`[^sqlspec-contract].
2. Split the largest `>2,300`-LOC Python monoliths into domain-focused, parameterized modules and absorb all 34 verified tiny 1–3 test unit files into owning modules without losing assertions[^monolith-queues][^monolith-client][^monolith-oracle][^monolith-fastapi].
3. Close verified low-coverage blind spots, add `hypothesis` and Rust `proptest` equivalence tests plus a SQLSpec microbenchmark gate, and enforce ratcheted Python, Rust, and TypeScript line and branch coverage gates in `Makefile` and CI[^makefile][^ci-yml].
4. Sync present-tense OKF knowledge chapters (including framework queue and live-state citations) and `AGENTS.md` to reflect the finalized polyglot test architecture[^agents-md].

### 1.2 Upstream Baseline & Cross-Chapter Inputs

- **Parent flow**: `polyglot-test-suite-overhaul` at commit `f9db7db3`[^root-spec].
- **From `ch01-fixtures-and-test-doubles`**: Canonical `settle(mode, value)` / `enter_context(mode, cm)` in `src/py/tests/_support/__init__.py` and protocol-verified `src/py/tests/_support/{sql,broker,http,storage,wasm}.py` replacing `unit/extensions/sqlspec/_doubles.py` and `adapters/_doubles.py`[^sqlspec-doubles][^sqlspec-adapter-doubles].
- **From `ch02-xdist-isolation-and-runners`**: Full `pytest -n auto` isolation and metadata-driven `%-test` targets in `Makefile`[^makefile].
- **From `ch03-rust-binary-consolidation`**: `ch04:t10` and `ch04:t11` declare explicit task dependency `"ch03:t06"` so `Makefile` coverage updates and final OKF/docs sync run strictly after `ch03`'s 17-binary consolidation and `rs-test` nextest changes land; Rust `proptest` equivalence tests in `ch04:t09` and `/tmp/vtb-*` SHM fallback unit tests in `ch04:t08` live inside inline `#[cfg(test)]` unit modules under `src/rs/vertebra-core/src/` so Cargo integration test binaries remain at 17[^root-spec].

### 1.3 Key Files & Interfaces Examined

| Area | Examined Sources | Interface / Artifact Owned in `ch04` |
|---|---|---|
| SQLSpec Contracts | `test_adapter_contract.py`, `sqlspec/_doubles.py`, `adapters/_doubles.py` | `mode` fixture (re-exporting `tests._support.{settle,enter_context}`), extended `AdapterContractCase`, `EventStoreContractExpectation` |
| Monolith Splits | `test_queue_backends_and_channels.py`, `unit/testing/test_client.py`, `oracle/test_driver.py`, `fastapi/test_plugin.py` | Split transport/domain modules, `_asgi_extension_contract.py`, SQLAlchemy/cloud-auth/DB-API matrices |
| Coverage & CI | `pyproject.toml`, `Makefile`, `.github/workflows/ci.yml`, `src/ts/vertebra-client/{package.json,biome.json}` | `tools/scripts/check_coverage_thresholds.py`, `vitest.config.ts`, `biome.json`, `make rs-coverage`, `make ts-coverage`, `tools/benchmarks/sqlspec_micro.py` |
| OKF & Docs | `AGENTS.md`, `root-spec` Section 3 | `knowledge/testing/{polyglot-test-matrix,agentic-review}.md`, `knowledge/workflow.md`, `knowledge/domains/framework/{distributed-queues-and-email,live-state}.md`, `knowledge/domains/telemetry/logging-tracing-and-genai.md`, `knowledge/domains/data/database-driver-limitations.md`, `AGENTS.md` |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **C4-R1 — Shared Sync/Async `mode` Parametrization (`ch04:t01`)**: Provide only the `mode` (`"sync" | "async"`) fixture in `src/py/tests/unit/extensions/sqlspec/conftest.py` and import/re-export canonical `settle(mode, value)` and `enter_context(mode, cm)` from `tests._support`, collapsing duplicated sync/async twins across `test_driver.py`, `test_proxy.py`, `test_provider.py`, `test_storage.py`, and `test_events.py`[^test-audit].
- **C4-R2 — SQLSpec `AdapterContractCase` Consolidation (`ch04:t02`)**: Extend `AdapterContractCase` with `EventStoreContractExpectation` and cross-adapter invariant specs (`statement_config` for all 12 engines, `session`, `pool`, `isolation`, `arrow`, `profile`, `data_dictionary`, `exception`, `litestar`, `event`, `mark_closed`, `reconcile`), delete all six `adapters/test_*_events.py` files, and slim the 12 `adapters/test_<engine>.py` suites to vendor-specific behavior saving `4,000`–`6,000 LOC`[^sqlspec-contract][^test-audit].
- **C4-R3 — Framework, Testing & ASGI Monolith Splits (`ch04:t03`)**: Merge the single channel-backend wiring test from `test_queue_backends_and_channels.py` into existing `src/py/tests/unit/framework/test_channels.py`, split the remaining 63 queue-backend tests into domain modules under 1,500 LOC (`test_queue_backends_sql.py`, `test_queue_backends_resp.py`, `test_queue_backends_shm_memory.py`), update `.github/workflows/ci-full.yml` Windows queue test paths, split `unit/testing/test_client.py` into HTTP, realtime, and DI-override suites, and extract `_asgi_extension_contract.py` shared by `fastapi/test_plugin.py` and `litestar/test_fastpath.py`[^monolith-queues][^monolith-client][^monolith-fastapi].
- **C4-R4 — DB & SQLAlchemy Monolith Splits (`ch04:t04`)**: Split `oracle/test_driver.py` into `test_driver_core.py`, `test_driver_leases_and_pool.py`, and `test_driver_sessionless_and_context.py`, split `db/driver/test_cloud_auth.py` by cloud vendor and token cache, split `db/dbapi/test_dbapi.py` into connection/cursor and type/error PEP 249 matrices, and unify `_ProtocolFakeGCP*` doubles + SQL-compilation matrices across `sqlalchemy/test_{gcp_dialects,dialects}.py`[^monolith-oracle][^test-audit].
- **C4-R5 — Tiny File Consolidation (`ch04:t05`)**: Absorb the 34 verified tiny 1–3 test files (`5,648 LOC`) under `src/py/tests/unit/` into their owning domain test modules without losing collected test cases or assertions[^test-audit].
- **C4-R6 — TypeScript Vitest Coverage Gate (`ch04:t06`)**: Add `src/ts/vertebra-client/vitest.config.ts`, install `@vitest/coverage-v8`, add `test:coverage` to `package.json`, add `"!**/coverage"` to `src/ts/vertebra-client/biome.json` `files.includes`, and enforce `lines: 85` and `branches: 80` thresholds[^ts-pkg][^root-spec].
- **C4-R7 — Verified Blind-Spot Closure (`ch04:t07`, `ch04:t08`)**: Add targeted behavioral branch-coverage suites closing low-coverage gaps in `build/` (`spa.py`, `packaging/standalone.py`, `_orchestrator.py`, `codegen/watch.py`), `sqlspec` (`postgres/events.py`, `oracle/events.py`, `litestar.py`, `bigquery/core.py`), `agent/mcp/proxy.py`, `framework/queues/backends/` (`core.py`, `memory.py`, `resp.py`, `sql.py`, `sqlite.py`, `duckdb.py`), `db/adapters/postgres/arrow.py`, and broker/SHM fallback paths (`extensions/broker/transport.py` error/cache behavior and `src/rs/vertebra-core/src/shm/unix.rs` `/tmp/vtb-*` `ShmRegion` fallback)[^test-audit].
- **C4-R8 — Property Equivalence & SQLSpec Microbenchmark Gate (`ch04:t09`)**: Add `hypothesis` to `pyproject.toml::[dependency-groups].test-core` (composed into `test`) and relock `uv.lock`, add `hypothesis` tests for parameter rebinding, identifier quoting, and Rust wire encoding vs `msgspec` equivalence, add inline Rust `proptest` unit tests in `vertebra-core` (reusing existing `[dev-dependencies]` `proptest`), and add `tools/benchmarks/sqlspec_micro.py` gating `provide_session()`, `select_one(Struct)`, `execute(return_format="json_bytes")`, and `SQLSpecPlugin` request overhead[^test-audit].
- **C4-R9 — Polyglot Coverage Gates & CI Enforcement (`ch04:t10`)**: Enable `branch = true`, `parallel = true`, and ratcheted `fail_under` in `pyproject.toml::[tool.coverage.run]` and `pyproject.toml::[tool.coverage.report]`, add `tools/scripts/check_coverage_thresholds.py` enforcing Python global `>= 85%` line / `>= 75%` branch and `>= 90%` on `extensions/sqlspec/driver/` and `native.py`, add `make rs-coverage` (`cargo llvm-cov --workspace --lcov`) and `make ts-coverage` in `Makefile`, and wire Python/Rust/TS coverage plus the microbenchmark gate into `.github/workflows/ci.yml` (depending on `ch03:t06`)[^pyproject-cov][^makefile][^ci-yml].
- **C4-R10 — OKF Knowledge & `AGENTS.md` Sync (`ch04:t11`)**: Update `polyglot-test-matrix.md`, `workflow.md`, `agentic-review.md`, `distributed-queues-and-email.md`, `live-state.md`, `logging-tracing-and-genai.md`, `database-driver-limitations.md`, and `AGENTS.md` in present tense (depending on `ch03:t06` and `ch04:t10`) and validate with `flow okf validate --strict --json`[^root-spec][^agents-md].

### Concrete Shared Contracts

1. **Sync/Async Mode Helper Contract** (`src/py/tests/unit/extensions/sqlspec/conftest.py` + `src/py/tests/_support/__init__.py`):
   - `unit/extensions/sqlspec/conftest.py` defines ONLY the `mode` fixture (`@pytest.fixture(params=("sync", "async"), ids=("sync", "async")) def mode(request: pytest.FixtureRequest) -> Literal["sync", "async"]`) and imports/re-exports canonical `settle` and `enter_context` from `tests._support`.
   - Canonical `async def settle[T](mode: Literal["sync", "async"], value: T | Awaitable[T]) -> T` (`src/py/tests/_support/__init__.py`): asserts `inspect.isawaitable(value)` matches `mode == "async"` before awaiting or returning, catching accidental sync/async contract drift.
   - Canonical `enter_context[T](mode: Literal["sync", "async"], cm: AbstractContextManager[T] | AbstractAsyncContextManager[T]) -> AbstractAsyncContextManager[T]` (`src/py/tests/_support/__init__.py`): wraps sync or async context managers behind one async `with` seam while asserting the expected `__enter__`/`__exit__` vs `__aenter__`/`__aexit__` protocol for `mode` and preserving `__notes__`.
2. **Extended `AdapterContractCase` & `EventStoreContractExpectation`** (`src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py`):
   - `EventStoreContractExpectation`: frozen slotted dataclass capturing expected queue table/schema, publish/claim/ack/nack SQL substrings, payload codec round-trip assertions, and channel filter expectations per engine.
   - `AdapterContractCase` gains optional declarative specs for `statement_config_dialect`, `statement_config_style`, `event_store_expectation`, `pool_contract`, `isolation_levels`, `supports_arrow`, `data_dictionary_contract`, and `profile_features`.
3. **Shared ASGI Extension Contract Harness** (`src/py/tests/unit/extensions/_asgi_extension_contract.py`):
   - `AsgiExtensionContractSpec`: frozen dataclass describing lifespan wiring, DI session scoping, exception-to-HTTP mapping, and streaming/JSON response round-trips reusable by FastAPI and Litestar extension tests.
4. **Coverage Threshold Gate Contract** (`tools/scripts/check_coverage_thresholds.py`):
   - CLI flags: `--python-json <path> --min-line 85 --min-branch 75 --strict-path src/py/vertebra/extensions/sqlspec/driver:90 --strict-path src/py/vertebra/extensions/sqlspec/native.py:90` and `--rust-lcov <path> --min-crate-line <pct>`.
   - Exits `0` only when every global and path/crate threshold passes; prints failing paths and percentages to stderr on exit `1`.
5. **Vitest Coverage Contract** (`src/ts/vertebra-client/vitest.config.ts`):
   - Uses `coverage.provider: "v8"`, `reporter: ["text", "lcov", "json-summary"]`, `include: ["src/**/*.ts"]`, `exclude: ["src/**/*.d.ts", "tests/**", "dist/**", "scripts/**"]`, and `thresholds: { lines: 85, branches: 80 }`.
6. **SQLSpec Microbenchmark Gate Contract** (`tools/benchmarks/sqlspec_micro.py`):
   - Measures four workloads (`provide_session`, `select_one_struct`, `execute_json_bytes`, `sqlspec_plugin_request`) over deterministic in-memory fixtures and supports `--check --json-out <path>` enforcing relative regression ceilings without external DB containers.

### Non-Goals / Out-of-Scope

- Production feature changes or runtime optimizations belong to `repo-wide-performance-and-debloat`, not `ch04`[^root-spec].
- Moving `pytest_databases` plugins (`ch01`), xdist live-DB table isolation (`ch02`), and 71-to-17 Cargo integration binary consolidation (`ch03`) are out of scope for `ch04`[^root-spec].
- Deleting behavioral assertions or weakening negative-path checks to inflate coverage percentages is strictly forbidden.

### Failure Modes / Invariants

- **Zero assertion regression**: Consolidated, parameterized, or absorbed test modules must preserve every distinct behavioral assertion and negative-path error check; `settle` and `enter_context` must fail loudly if an async path returns a non-awaitable or vice versa.
- **No Cargo binary regression**: Rust `proptest` tests in `ch04:t09` must stay inside `#[cfg(test)]` unit modules under `src/` so workspace integration binaries never exceed `ch03`'s 17-binary cap[^root-spec].
- **Wheel isolation invariant**: Neither `tests/_support/`, `tools/benchmarks/sqlspec_micro.py`, nor `tools/scripts/check_coverage_thresholds.py` may enter published wheels.
- **Parallel coverage combine invariant**: Enabling `parallel = true` in `pyproject.toml` emits `.coverage.<host>.<pid>.<rand>` shards; `make coverage` and CI must run `coverage combine` before `coverage xml`, `coverage json`, `coverage html`, and threshold checks.
- **Makefile and CI workflow path sync invariant**: Splitting `test_queue_backends_and_channels.py` requires `ch02:t07`'s `Makefile` `%-test` rule to select queue/channel suites via directory/glob patterns and `ch04:t03` to update `.github/workflows/ci-full.yml` Windows queue test paths to `test_queue_backends_shm_memory.py`[^makefile].

## 3. Documentation & OKF Knowledge Plan

Tracking `[8/8 files documented]` (executed in `ch04:t11`):

- [x] `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Document sync/async `mode` parametrization, `AdapterContractCase`, monolith layout, `hypothesis`/`proptest` equivalence tests, and Python/Rust/TS coverage thresholds.
- [x] `.agents/bundles/knowledge/workflow.md` — Document `make coverage` branch/parallel combine workflow, `make rs-coverage`, `make ts-coverage`, and SQLSpec microbenchmark gate.
- [x] `.agents/bundles/knowledge/testing/agentic-review.md` — Document branch-coverage thresholds, property-equivalence expectations, and strict anti-sprawl test review rules.
- [x] `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md` — Update retired `test_queue_backends_and_channels.py` citations to split `test_queue_backends_{sql,resp,shm_memory}.py` and `test_channels.py`.
- [x] `.agents/bundles/knowledge/domains/framework/live-state.md` — Update retired `unit/testing/test_client.py` citations to split `test_client_{http,realtime,di_overrides}.py`.
- [x] `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` — Replace retired `test_db_propagation.py` source, link, and footnote with `src/py/tests/unit/telemetry/test_otel.py`.
- [x] `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` — Update retired `adapters/{spanner,bigquery}/_doubles.py` prose paths to `src/py/tests/_support/sql_adapters/{spanner,bigquery}.py`.
- [x] `AGENTS.md` — Update Quick Verification Commands with `make rs-coverage`, `make ts-coverage`, and updated `make coverage` branch-gate behavior[^agents-md].

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Verification Strategy | Primary Evidence / Gate |
|---|---|---|---|
| C4-R1 | `ch04:t01` | `characterization` | `pytest src/py/tests/unit/extensions/sqlspec/test_{driver,proxy,provider,storage,events}.py -q --tb=short` |
| C4-R2 | `ch04:t02` | `characterization` | `pytest src/py/tests/unit/extensions/sqlspec/adapters -q --tb=short` |
| C4-R3 | `ch04:t03` | `characterization` | `pytest src/py/tests/unit/framework/test_queue_backends_{sql,resp,shm_memory}.py src/py/tests/unit/framework/test_channels.py src/py/tests/unit/testing/test_client_*.py src/py/tests/unit/extensions/fastapi/test_plugin.py src/py/tests/unit/extensions/litestar/test_fastpath.py -q --tb=short` |
| C4-R4 | `ch04:t04` | `characterization` | `pytest src/py/tests/unit/db/adapters/oracle src/py/tests/unit/extensions/sqlalchemy src/py/tests/unit/db/driver src/py/tests/unit/db/dbapi -q --tb=short` |
| C4-R5 | `ch04:t05` | `characterization` | All 32 absorbed source tiny files removed, both merged tiny pairs (`test_codegen_procedures.py`, `test_client_request_app.py`) have `>= 4` tests, and `pytest -n auto` passes on all 29 owning target modules |
| C4-R6 | `ch04:t06` | `behavior_tdd` | `cd src/ts/vertebra-client && bun run test:coverage && bun run lint` passes `lines >= 85`, `branches >= 80` with `!**/coverage` in `biome.json` |
| C4-R7 | `ch04:t07`, `ch04:t08` | `behavior_tdd` | Targeted `--cov` branch checks over `build/`, `sqlspec`, `agent/mcp/proxy.py`, `framework/queues/backends/`, `db/adapters/postgres/arrow.py`, `extensions/broker/transport.py`, and Rust `shm::unix` `/tmp/vtb-*` fallback |
| C4-R8 | `ch04:t09` | `behavior_tdd` | `pytest` on `test_property_equivalence.py` + `test_microbench_contract.py`, `cargo test -p vertebra-core --lib wire_proptests`, `python -m tools.benchmarks.sqlspec_micro --check` |
| C4-R9 | `ch04:t10` | `integration_acceptance` | `pytest src/py/tests/unit/testing/test_coverage_thresholds.py`, `make ts-coverage`, `make rs-coverage` dry-check, YAML lint of `.github/workflows/ci.yml` |
| C4-R10 | `ch04:t11` | `static_validation` | `flow okf validate --strict --json` and `make review-check` |

## 5. Implementation Plan

- [x] [fe3a6a4b] `ch04:t01` — Add shared sync/async `mode` fixture (re-exporting canonical `tests._support.{settle,enter_context}`) and parametrize core SQLSpec suites (`tasks/t01-sqlspec-sync-async-mode-fixture.md`)
- [x] [8e2fc33f] `ch04:t02` — Fold 6 `*_events.py` files and 12-adapter repeated invariants into `AdapterContractCase` (`tasks/t02-sqlspec-adapter-contract-matrix.md`)
- [x] [c9c2a6eb] `ch04:t03` — Split framework queue/channel (3 domain queue files + existing `test_channels.py` + `ci-full.yml`), testing client, and FastAPI/Litestar ASGI monoliths (`tasks/t03-split-framework-testing-asgi-monoliths.md`)
- [x] [5ed348c9] `ch04:t04` — Split Oracle driver (`core`, `leases_and_pool`, `sessionless_and_context`), SQLAlchemy dialect, cloud-auth, and DB-API monoliths (`tasks/t04-split-db-sqlalchemy-monoliths.md`)
- [x] [99374ad5] `ch04:t05` — Absorb all 34 verified tiny 1–3 test unit files into owning domain modules (`tasks/t05-consolidate-tiny-unit-test-files.md`)
- [x] [1df9a430] `ch04:t06` — Add `vitest.config.ts`, `@vitest/coverage-v8` line/branch gate, and `biome.json` `!**/coverage` ignore for `@vertebra/client` (`tasks/t06-ts-vitest-coverage-config.md`)
- [x] [7c062f16] `ch04:t07` — Close low-coverage branch blind spots in `build/` (`spa`, `packaging/standalone`, `_orchestrator`, `codegen/watch`) and `sqlspec` (`tasks/t07-close-build-and-sqlspec-blind-spots.md`)
- [x] [4372fbb6] `ch04:t08` — Close low-coverage branch blind spots in `mcp/proxy.py`, `queues/backends/`, `postgres/arrow.py`, broker transport, and Rust `ShmRegion` `/tmp/vtb-*` fallback (`tasks/t08-close-mcp-queues-arrow-shm-blind-spots.md`)
- [x] [6f61ecd5] `ch04:t09` — Add `hypothesis` dependency + `uv.lock`, `hypothesis`/`proptest` equivalence tests, and SQLSpec microbenchmark gate (`tasks/t09-property-equivalence-and-sqlspec-microbench.md`)
- [x] [1116d931] `ch04:t10` — Enable Python branch/parallel coverage thresholds, `make rs-coverage`, `make ts-coverage`, and CI gates (`tasks/t10-polyglot-coverage-gates-and-ci.md`)
- [x] [0dc8feb7] `ch04:t11` — Sync 8 OKF knowledge chapters and `AGENTS.md` (`tasks/t11-sync-testing-okf-knowledge-and-agents-md.md`)

### Fast Chapter Gate (`< 60s`)

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/sqlspec tools/scripts/check_coverage_thresholds.py tools/benchmarks/sqlspec_micro.py \
  && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py src/py/tests/unit/testing/test_coverage_thresholds.py -q --tb=short \
  && (cd src/ts/vertebra-client && NODE_OPTIONS="${NODE_OPTIONS:+${NODE_OPTIONS} }--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bun run test:coverage) \
  && flow okf validate --strict --json
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`, `last_verified_checkpoint: 1a878142`, `last_reviewed_commit: 1a878142`).
- **Remaining tasks**: None — all 11 tasks (`ch04:t01`–`ch04:t11`) are `completed` and independently reviewed.
- **Documentation**: `[8/8 files documented]` synced in `0dc8feb7`.

[^root-spec]: `../../spec.md`
[^test-audit]: `../../research/polyglot-test-suite-overhaul_20261219.md`
[^sqlspec-contract]: `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::AdapterContractCase`
[^sqlspec-doubles]: `src/py/tests/unit/extensions/sqlspec/_doubles.py`
[^sqlspec-adapter-doubles]: `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py`
[^monolith-queues]: `src/py/tests/unit/framework/test_queue_backends_and_channels.py`
[^monolith-client]: `src/py/tests/unit/testing/test_client.py`
[^monolith-oracle]: `src/py/tests/unit/db/adapters/oracle/test_driver.py`
[^monolith-fastapi]: `src/py/tests/unit/extensions/fastapi/test_plugin.py`
[^pyproject-cov]: `pyproject.toml`
[^makefile]: `Makefile`
[^ci-yml]: `.github/workflows/ci.yml`
[^ts-pkg]: `src/ts/vertebra-client/package.json`
[^agents-md]: `AGENTS.md`
