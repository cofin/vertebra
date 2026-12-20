---
type: Spec
parent_flow: polyglot-test-suite-overhaul
chapter_id: ch02-xdist-isolation-and-runners
title: "xdist Parallel Isolation and Unified Test Runners"
description: "Fix ConformanceGate xdist aggregation, isolate integration database objects and unit global state, and unify Makefile and CI parallel test runners."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch01-fixtures-and-test-doubles
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: 7aabb8ff
last_reviewed_commit: 7aabb8ff
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
  - by: agent:chapter-reviewer
    at: "2026-12-20T01:19:30Z"
    commit: 7aabb8ff
sources:
  - id: test-audit
    resource: repo:.agents/bundles/specs/polyglot-test-suite-overhaul/research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: root-conftest
    resource: repo:src/py/tests/conftest.py
    title: "Root pytest configuration and xdist SHM cleanup tracking"
  - id: int-conftest
    resource: repo:src/py/tests/integration/conftest.py
    title: "Integration ConformanceGate hooks and Docker service fixtures"
  - id: conformance-gate
    resource: repo:src/py/tests/integration/conformance_gate.py
    title: "ConformanceGate zero-skip evaluation and engine version matrix"
  - id: db-conformance
    resource: repo:src/py/tests/integration/db/test_driver_conformance.py
    title: "Cross-engine conformance suite with shared table names"
  - id: oracle-native
    resource: repo:src/py/tests/integration/db/test_oracle_native.py
    title: "Oracle native integration suite with hardcoded tables and AQ queues"
  - id: lease-broker-unit
    resource: repo:src/py/tests/unit/extensions/broker/test_lease_broker.py
    title: "Unit broker suite with unrestored os.environ.pop calls"
  - id: makefile
    resource: repo:Makefile
    title: "Local py-test and per-engine test targets"
  - id: ci-yml
    resource: repo:.github/workflows/ci.yml
    title: "CI 2-stage parallel and serial Python test configuration"
tags:
  - testing
  - pytest
  - xdist
  - isolation
  - makefile
  - ci
---

# xdist Parallel Isolation and Unified Test Runners

<!-- truth: start -->
- **Chapter**: `ch02-xdist-isolation-and-runners` of `polyglot-test-suite-overhaul` (`depends_on_chapters: [ch01-fixtures-and-test-doubles]`, `plan_commit: f9db7db3`).
- **Outcome**: Unblocks full `pytest -n auto --dist loadscope` across unit and live integration suites and replaces 12 uneven engine Makefile recipes with one metadata-driven `%-test` rule covering 15 engines.
- **Core fixes**: Controller-side `ConformanceGate` aggregation via `pytest_runtest_logreport`, `worker_table_prefix` / `unique_table_name` fixtures for 11 non-Postgres Docker services, tracked `unique_shm_name` usage, isolated table/queue/bind-key names across 10 integration files, and isolated Django/env/cwd state across 14 unit files.
- **Task DAG**: 7 disjoint tasks (`ch02:t01`..`ch02:t07`); `t01`, `t02`, `t05`, `t06` start in parallel, `t03` and `t04` depend on `t01`, and `t07` converges after `t01`–`t06`.
- **Fast check**: `< 60s` Ruff check plus offline xdist isolation, broker, and Django unit tests.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Live integration suites in `integration/{db,extensions,embeddings}` currently run serially in CI (`.github/workflows/ci.yml::canary-python` and `.github/workflows/ci.yml::test-python-matrix`)[^ci-yml] and locally (`Makefile::py-test`)[^makefile] because concrete shared-state bugs break under `pytest-xdist`[^test-audit]. `ConformanceGate` populates only worker-local state in `integration/conftest.py::pytest_runtest_makereport` and fails empty worker shards in `integration/conftest.py::pytest_sessionfinish`[^int-conftest]. Eleven non-Postgres Docker services share one container schema across workers while 10 integration files hardcode table, stored-procedure, queue, index, and `bind_key` names[^db-conformance][^oracle-native]. Unit tests also mutate global process state across 9 Django setup files, 4 direct `os.environ` mutators (`test_lease_broker.py::test_native_lease_broker_from_env_fd_inheritance` pops without restoring)[^lease-broker-unit], 1 `os.chdir()` caller, and ad-hoc POSIX SHM names bypassing root `src/py/tests/conftest.py::_issued_shm_names` and `_cleanup_shm` tracking[^root-conftest]. Separately, `Makefile` duplicates 12 inconsistent `<engine>-test` targets where `postgres-test` runs 0 Python tests and `bigquery`, `spanner`, and `datafusion` targets are absent[^makefile].

Objectives:
1. Aggregate `ConformanceGate` outcomes on the xdist controller and expose per-worker table/identifier isolation fixtures.
2. Route all real POSIX SHM test allocations through tracked `unique_shm_name()` helpers.
3. Eliminate hardcoded database object and `bind_key` collisions across all 10 flagged integration test files.
4. Eliminate process-global Django, `os.environ`, and `os.chdir()` mutations across all 14 flagged unit test files.
5. Mirror CI's 2-stage parallel layout in `Makefile` `py-test`, enable `-n auto --dist loadscope` for `integration/{db,extensions,embeddings}` in `Makefile` and `ci.yml`, and unify all 15 `<engine>-test` targets behind one `%-test` rule.

### 1.2 Upstream Baseline & Coordination

- **Upstream chapter**: Runs after `ch01-fixtures-and-test-doubles` moves `pytest_databases` plugin registration into `src/py/tests/integration/conftest.py::pytest_configure` via `config.pluginmanager.import_plugin` and consolidates `*_doubles.py`.
- **Sibling PR boundary**: Do not edit `src/py/tests/unit/test_freethreaded_gil.py`, `src/py/tests/unit/db/test_optional_driver_wheels.py`, or `Makefile::STUBTEST_MODULES`.

### 1.3 Relevant OKF Knowledge & Skills

- Knowledge: `knowledge/testing/polyglot-test-matrix.md`, `knowledge/workflow.md`.
- Skills: `review-tests`, `tests-specialist`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R2.1 — Controller-Side `ConformanceGate` & Worker Naming Fixtures (`ch02:t01`)**: Refactor `ConformanceGate` hooks in `src/py/tests/integration/conftest.py`[^int-conftest] and `src/py/tests/integration/conformance_gate.py`[^conformance-gate] to attach serializable engine metadata in `pytest_runtest_makereport`, aggregate outcomes on the controller in `pytest_runtest_logreport`, and skip per-worker `pytest_sessionfinish` gating when `hasattr(config, "workerinput")`. Add `worker_table_prefix` and `unique_table_name` fixtures isolating the 11 non-Postgres Docker services while keeping PostgreSQL `xdist_postgres_isolation_level() -> "template"`.
- **R2.2 — Tracked Unique SHM Names (`ch02:t02`)**: Wire `unique_shm_name()` to root `_issued_shm_names` teardown tracking (`src/py/tests/conftest.py`)[^root-conftest] and convert hardcoded and ad-hoc real POSIX SHM segment names across unit suites to `unique_shm_name(...)`.
- **R2.3 — Integration DB Object Isolation (`ch02:t03`)**: Replace hardcoded table, procedure, and AQ queue names across `test_driver_conformance.py`[^db-conformance], `test_oracle_native.py`[^oracle-native], and `test_{mssql,mysql,db2,sybase}_native.py` using `unique_table_name` with cleanup in `finally`.
- **R2.4 — Integration Extension Isolation (`ch02:t04`)**: Remove cached static tables and unguarded `django.setup()` in `test_django_mssql_live.py` and `test_gcp_emulators_live.py`, and replace hardcoded tables and `bind_key="shared"` in `test_db2_sybase_extensions_live.py` and `test_multiprocess_pool_sharing.py`.
- **R2.5 — Unit Django State Isolation (`ch02:t05`)**: Replace raw `django.setup()` and `settings.configure()` across the 9 flagged unit test files with an idempotent setup helper and `override_settings` restoration.
- **R2.6 — Unit Environment & CWD Isolation (`ch02:t06`)**: Replace direct `os.environ` mutations across the 4 flagged files (including unrestored `os.environ.pop` in `test_lease_broker.py::test_native_lease_broker_from_env_fd_inheritance`[^lease-broker-unit] and `tests/_support/sql_adapters/spanner.py::in_process_spanner_wire_server`) and `os.chdir()` in `unit/cli/test_cli_js.py` with `monkeypatch` or `patch.dict`.
- **R2.7 — Unified Parallel Runners & Metadata `%-test` Rule (`ch02:t07`)**: Update `Makefile` `py-test` and `ci.yml`[^ci-yml] to run both stages with `-n auto --dist loadscope`, and replace the 12 `<engine>-test` recipes in `Makefile`[^makefile] with one metadata-driven `%-test` static pattern rule covering 15 engines (fixing `postgres-test` Python execution and adding `bigquery`, `spanner`, and `datafusion`).

### Concrete Contracts

#### 1. `ConformanceGate` xdist Hook Protocol (`src/py/tests/integration/conftest.py`)

- Property key: `_CONFORMANCE_ENGINES_PROP = "vtb_conformance_engines"`.
- `pytest_runtest_makereport(item, call)` (`hookwrapper=True`): when `gate.active`, append `(_CONFORMANCE_ENGINES_PROP, sorted(ConformanceGate.item_engines(item)))` to `report.user_properties` if absent; never call `gate.record(...)` inside `makereport`.
- `_ConformanceGateControllerPlugin`: registered in `pytest_configure(config)` only when `gate.active and not hasattr(config, "workerinput")`; implements `pytest_runtest_logreport(self, report)` to read `_CONFORMANCE_ENGINES_PROP` from `report.user_properties` and call `self._gate.record(report.nodeid, frozenset(engines), report)`.
- `pytest_sessionfinish(session, exitstatus)`: return early when `hasattr(session.config, "workerinput")`; otherwise fail session if `gate.active and gate.failures()`.

#### 2. Per-Worker Naming Contract (`src/py/tests/integration/conftest.py`)

- `make_unique_identifier(prefix: str, stem: str = "tbl", *, max_len: int = 63, uppercase: bool = False) -> str`: produces `<prefix>_<stem>_<hex6>` matching `^[A-Za-z][A-Za-z0-9_]*$`, truncating only `<stem>` when total length exceeds `max_len` so worker prefix and 6-char hex suffix stay intact.
- `@pytest.fixture(scope="session") def worker_table_prefix(worker_id: str) -> str`: sanitizes `worker_id` to `[a-z0-9_]` and returns `f"vtb_{sanitized}"`.
- `@pytest.fixture def unique_table_name(worker_table_prefix: str) -> Callable[..., str]`: binds `prefix=worker_table_prefix` onto `make_unique_identifier`.
- Engine length ceilings: Oracle AQ queue/table names pass `max_len=24, uppercase=True`; Sybase ASE and Db2 tables/procs pass `max_len=30`.

#### 3. Unit Django Isolation Helper (`src/py/tests/unit/extensions/django/_isolation.py`)

- `ensure_django_configured(**defaults: Any) -> None`: configures `django.conf.settings` and runs `django.setup()` once per worker process if `not settings.configured`.
- `isolated_django_settings(**overrides: Any) -> Iterator[None]`: calls `ensure_django_configured()`, enters `django.test.override_settings(**overrides)`, and closes/resets touched `django.db.connections` entries on exit.

#### 4. Metadata-Driven `Makefile` `%-test` Rule (`Makefile`)

- `TEST_ENGINES := sqlite duckdb mysql mssql oracle postgres redis valkey databricks mongodb db2 sybase bigquery spanner datafusion`.
- Per-engine variables: `ENGINE_RS_ARGS_<e>` (optional), `ENGINE_RS_PY_ENV_<e>` (`1` when PyO3 Rust tests need `$(rust_test_env)`), `ENGINE_STUB_<e>` (optional), `ENGINE_PY_PATHS_<e>` (dedicated engine unit, `$(wildcard ...)` SQLSpec adapter, and dialect suites run without `-k`), `ENGINE_PY_SHARED_<e>` and `ENGINE_PY_FILTER_<e>` (optional shared multi-engine suites using directory/glob patterns for `sqlspec/adapters` and `unit/framework/test_queue_*.py` + `test_channels.py` run with `-k`).
- `datafusion` omits `ENGINE_RS_ARGS_datafusion` and `ENGINE_STUB_datafusion` cleanly because it has no standalone Rust crate or stub module.
- `py-test` runs Stage 1 (`unit` + `integration/{server,agent,framework}`) and Stage 2 (`integration/{db,extensions,embeddings}`) with `-n auto --dist loadscope $(PYTEST_ARGS)`.

### Non-Goals / Out-of-Scope

- Do not refactor production database drivers, broker internals, or SQLSpec runtime behavior.
- Do not change coverage thresholds or `pyproject.toml` coverage flags (owned by `ch04`).
- Do not modify Rust integration binary layout or `cargo nextest` local auto-detection in `rs-test` (owned by `ch03`).

### Failure Modes / Invariants

- `make db-conformance ENGINE=<engine>` must still fail on any skipped, xfailed, or zero-executed gated test under both serial and `-n auto` execution.
- A worker shard receiving 0 gated tests under `-n auto` must exit cleanly while the controller enforces non-zero aggregate runs across all shards.
- No live DB test may leak tables, stored procedures, indexes, AQ queues, or `/dev/shm` segments after test failure; every provisioned resource drops in `finally` or worker teardown.
- `make <engine>-test` for all 15 engines must execute dedicated engine tests without accidentally deselecting tests whose function names omit the engine substring.

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/2 chapter-relevant files documented]` (finalized at flow closeout):

- [ ] `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Document controller-side `ConformanceGate` xdist aggregation, `worker_table_prefix` / `unique_table_name`, SHM audit rules, and full `-n auto` integration execution.
- [ ] `.agents/bundles/knowledge/workflow.md` — Document 2-stage parallel `make py-test` and metadata-driven `%-test` targets covering all 15 engines.

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Owning Files | Verification Strategy |
|---|---|---|---|
| R2.1 | `ch02:t01` | `integration/conftest.py`, `integration/conformance_gate.py` | `behavior_tdd` |
| R2.2 | `ch02:t02` | `tests/conftest.py`, `shm_test_support.py`, 6 SHM unit files | `characterization` |
| R2.3 | `ch02:t03` | `integration/db/test_{driver_conformance,oracle,mssql,mysql,db2,sybase}_*.py` | `integration_acceptance` |
| R2.4 | `ch02:t04` | `integration/extensions/test_{django_mssql,db2_sybase_extensions,multiprocess_pool_sharing,gcp_emulators}_*.py` | `integration_acceptance` |
| R2.5 | `ch02:t05` | `unit/extensions/django/_isolation.py` + 9 unit Django files | `characterization` |
| R2.6 | `ch02:t06` | `test_lease_broker.py`, `tests/_support/sql_adapters/spanner.py`, `test_runtime_tuning.py`, `litestar/test_plugin.py`, `test_cli_js.py` | `behavior_tdd` |
| R2.7 | `ch02:t07` | `Makefile`, `.github/workflows/ci.yml` | `static_validation` |

## 5. Implementation Plan

- [x] [fddab8fd] `ch02:t01` — Fix `ConformanceGate` controller-side xdist aggregation and add `worker_table_prefix` / `unique_table_name` fixtures (`tasks/t01-conformance-gate-xdist-and-worker-fixtures.md`)
- [x] [dca7026f] `ch02:t02` — Wire `unique_shm_name()` to root worker SHM teardown and replace hardcoded/ad-hoc SHM segment names (`tasks/t02-audit-and-uniquify-shm-names.md`)
- [x] [4522ddd2] `ch02:t03` — Replace hardcoded tables, procs, and AQ queues across all 6 flagged `integration/db/` files (`tasks/t03-isolate-integration-db-tables-and-queues.md`)
- [x] [22a20961] `ch02:t04` — Isolate cached Django tables, `django.setup()`, extension tables, and `bind_key` across all 4 flagged `integration/extensions/` files (`tasks/t04-isolate-integration-extension-tables-and-django.md`)
- [x] [1a53964e] `ch02:t05` — Isolate `django.setup()` and `settings.configure()` across all 9 flagged unit test files (`tasks/t05-isolate-unit-django-setup.md`)
- [x] [d73cb38c] `ch02:t06` — Replace direct `os.environ` mutations and `os.chdir()` across all 5 flagged unit files (`tasks/t06-isolate-unit-env-and-cwd.md`)
- [x] [b540c764] `ch02:t07` — Mirror CI parallel stages in `Makefile` `py-test`, enable `-n auto` on `integration/{db,extensions,embeddings}`, and unify all 15 `<engine>-test` targets (`tasks/t07-unify-makefile-and-ci-parallel-runners.md`)

### Fast Chapter Check (`< 60s`)

```bash
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/unit/extensions/django && uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate_xdist.py src/py/tests/unit/test_conftest_shm_cleanup.py src/py/tests/unit/db/test_integration_db_isolation_contract.py src/py/tests/unit/extensions/test_integration_extensions_isolation_contract.py src/py/tests/unit/test_env_cwd_isolation.py src/py/tests/unit/test_makefile_engine_targets.py src/py/tests/unit/extensions/broker src/py/tests/unit/extensions/django -n auto -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`, `last_reviewed_commit: 7aabb8ff`).
- **Completed tasks**: `7/7` completed and independently reviewed (`ch02:t01`..`ch02:t07`).
- **Next step**: Complete `ch03-rust-binary-consolidation` and `ch04-contracts-monoliths-and-coverage`.

[^test-audit]: `.agents/bundles/specs/polyglot-test-suite-overhaul/research/polyglot-test-suite-overhaul_20261219.md`
[^root-conftest]: `src/py/tests/conftest.py`
[^int-conftest]: `src/py/tests/integration/conftest.py`
[^conformance-gate]: `src/py/tests/integration/conformance_gate.py`
[^db-conformance]: `src/py/tests/integration/db/test_driver_conformance.py`
[^oracle-native]: `src/py/tests/integration/db/test_oracle_native.py`
[^lease-broker-unit]: `src/py/tests/unit/extensions/broker/test_lease_broker.py`
[^makefile]: `Makefile`
[^ci-yml]: `.github/workflows/ci.yml`
