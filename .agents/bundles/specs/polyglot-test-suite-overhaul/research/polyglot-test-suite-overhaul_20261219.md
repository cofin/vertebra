---
type: Research
title: "Polyglot Test Suite Overhaul: Coverage, Isolation, and Maintainability"
description: "Source-verified overhaul plan for Python, Rust, and TypeScript test suites targeting higher line and branch coverage, full xdist parallelization, faster Cargo links, and 30-40% less sprawl and duplication."
status: stable
state: promoted
promoted_to: polyglot-test-suite-overhaul
tags:
  - research
  - testing
  - coverage
  - pytest
  - rust
  - vitest
generated:
  by: agent:researcher
  at: "2026-12-19T19:50:00Z"
verified:
  - by: agent:researcher
    at: "2026-12-19T19:50:00Z"
    commit: "63857e00"
sources:
  - id: root-conftest
    resource: repo:src/py/tests/conftest.py
    title: "Root pytest configuration loading 22 pytest_databases plugins and SHM cleanup"
  - id: unit-conftest
    resource: repo:src/py/tests/unit/conftest.py
    title: "Unit pytest configuration embedding 601-LOC Resp3FakeServer"
  - id: integration-conftest
    resource: repo:src/py/tests/integration/conftest.py
    title: "Integration ConformanceGate and Docker service isolation fixtures"
  - id: pyproject-cov
    resource: repo:pyproject.toml
    title: "Coverage configuration without branch tracking and pytest addopts"
  - id: makefile
    resource: repo:Makefile
    title: "Local rs-test, py-test, coverage, and per-engine test targets"
  - id: ci-workflow
    resource: repo:.github/workflows/ci.yml
    title: "CI nextest execution and 2-stage serial vs parallel pytest split"
  - id: sqlspec-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/_doubles.py
    title: "Core SQLSpec unit test doubles (995 LOC)"
  - id: sqlspec-adapter-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py
    title: "SQLSpec adapter unit test doubles (891 LOC)"
  - id: sqlspec-contract
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::AdapterContractCase
    title: "Data-driven SQLSpec adapter contract harness"
  - id: db-conformance
    resource: repo:src/py/tests/integration/db/test_driver_conformance.py
    title: "Live DB conformance suite with shared table names"
  - id: oracle-native-int
    resource: repo:src/py/tests/integration/db/test_oracle_native.py
    title: "Live Oracle native integration tests with hardcoded tables and AQ queues"
  - id: django-mssql-int
    resource: repo:src/py/tests/integration/extensions/test_django_mssql_live.py
    title: "Live Django MSSQL integration test with global django.setup and cached tables"
  - id: mp-pool-int
    resource: repo:src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py
    title: "Multiprocess pool sharing integration tests with hardcoded tables and bind keys"
  - id: lease-broker-unit
    resource: repo:src/py/tests/unit/extensions/broker/test_lease_broker.py
    title: "Unit test mutating os.environ without restore"
  - id: rs-db-cargo
    resource: repo:src/rs/vertebra-db/Cargo.toml
    title: "Feature-gated vertebra-db integration test binaries"
  - id: ts-package
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript Vitest scripts without coverage tooling"
  - id: monolith-queues
    resource: repo:src/py/tests/unit/framework/test_queue_backends_and_channels.py
    title: "Largest Python unit test monolith (3,339 LOC)"
  - id: monolith-client
    resource: repo:src/py/tests/unit/testing/test_client.py
    title: "Testing client monolith (3,234 LOC)"
  - id: monolith-oracle
    resource: repo:src/py/tests/unit/db/adapters/oracle/test_driver.py
    title: "Oracle driver unit test monolith (3,120 LOC)"
  - id: monolith-fastapi
    resource: repo:src/py/tests/unit/extensions/fastapi/test_plugin.py
    title: "FastAPI extension unit test monolith (2,844 LOC)"
---

# Polyglot Test Suite Overhaul: Coverage, Isolation, and Maintainability

<!-- truth: start -->
- **Baseline (`63857e00`)**: **~601,750+ test LOC** across Python (`418,380 LOC`, 634 files, 8,398 `test_*` functions), Rust (`82,622 LOC` across **71 separate Cargo integration test binaries** in 17 crates + ~`85,159 LOC` inline `#[cfg(test)]`), and TypeScript (`15,596 LOC`, 32 files).
- **Coverage blind spots**: `pyproject.toml` omits `branch = true` (0% branch coverage; stale Dec 13 `coverage.xml` at 83.96% line / 0.00% branch; CI only collects un-gated coverage on Python 3.14 canary); Rust and TypeScript have **0% automated coverage gates**.
- **Fixture & runner drag**: Root `src/py/tests/conftest.py` eagerly loads **22 `pytest_databases` Docker plugins** used by 0 unit tests; `unit/conftest.py` embeds a 601-LOC `Resp3FakeServer`; `vertebra-postgres` compiles **39 separate integration test binaries**; local `Makefile` `rs-test` lacks `cargo nextest` auto-detect; `postgres-test` runs 0 Python tests; `bigquery`/`spanner`/`datafusion` test targets are missing.
- **Sprawl & duplication**: `18,040 LOC` of Python doubles (`20` `*_doubles.py` = `8,961 LOC` + `476` inline fake classes = `9,079 LOC`), `3,062` `monkeypatch` refs, `25` files >`2,000 LOC`, `49` tiny 1–3 test files (`9,743 LOC`), `7,283 LOC` across 8 duplicated Rust `broker_pinning_tests.rs` files.
- **Overhaul targets**: Cut **30%–40% test LOC**, consolidate **71 -> 17 Cargo integration binaries**, unblock full `pytest -n auto` parallelization across `integration/{db,extensions,embeddings}`, and enable ratcheted polyglot line + branch coverage gates.
<!-- truth: end -->

## 1. Quantitative Baseline (`63857e00`)

| Layer | Files | LOC | Key Sprawl, Coverage & Speed Bottlenecks |
|---|---:|---:|---|
| **Python** (`src/py/tests/`) | 634 | `418,380` | `0.96x` production Python LOC; `8,398` `test_*` functions; `1` `Test*` class + `2,676` inline helper/fake/model classes; `18,040 LOC` doubles (`20` `*_doubles.py` + `476` inline fakes); `3,062` `monkeypatch` refs; `49` tiny files (1–3 tests, `9,743 LOC`); `25` monoliths >`2,000 LOC`; `22` Docker plugins loaded in root `conftest.py` |
| **Rust** (`src/rs/`) | 109 ext + inline | `~167,781` | `82,622 LOC` external integration tests compiled into **71 binaries** across 17 crates (`39` in `vertebra-postgres` alone); `7,283 LOC` duplicated across 8 `broker_pinning_tests.rs`; `0%` Rust coverage gate |
| **TypeScript** (`src/ts/vertebra-client/tests/`) | 32 | `15,596` | `0.91x` TS source LOC; no `vitest.config.ts`, no `@vitest/coverage-v8`, `0%` TS coverage gate |

## 2. Pillar A — Isolate Heavy Fixtures & Unify Test Doubles (-12k–14k LOC)

1. **Move 22 Docker plugins out of root `conftest.py`** (`src/py/tests/conftest.py:25-54`)[^root-conftest]:
   - All 22 `pytest_databases.docker.*` / `embedded.*` plugins are imported unconditionally on every unit test invocation even though 0 unit tests use them. Move `pytest_plugins` into `src/py/tests/integration/conftest.py`[^integration-conftest].
   - Extract the 601-LOC `Resp3FakeServer` out of `src/py/tests/unit/conftest.py`[^unit-conftest] into an opt-in helper module `src/py/tests/_support/resp_server.py`.
2. **Collapse 20 `*_doubles.py` (`8,961 LOC`) + 476 inline fake classes (`9,079 LOC`) into `src/py/tests/_support/`**:
   - `tests/_support/sql.py`: Unify `unit/extensions/sqlspec/_doubles.py` (995 LOC)[^sqlspec-doubles], `unit/extensions/sqlspec/adapters/_doubles.py` (891 LOC)[^sqlspec-adapter-doubles], `unit/db/_doubles.py` (306 LOC), and 119 inline fake classes across SQLSpec core/adapter tests (`adapters/test_oracle.py` 25 classes, `test_native_sqlspec_plugin.py` 14, `test_driver.py` 15, `test_bigquery.py` 9, `test_spanner.py` 9, `test_cache_hit.py` 8, `test_databricks_events.py` 8, `test_databricks.py` 6, `test_db2.py` 5, `test_sybase.py` 5).
   - Add protocol-verified shared fakes in `tests/_support/{broker,http,storage,wasm}.py`.
3. **Reduce `monkeypatch` sprawl (`3,062` refs)**: Prefer DI overrides and real embedded engines (`sqlite:///:memory:`, `duckdb:///:memory:`, in-process `DataFusion`, `memory://` `ObjectStore`) over patching private module attributes.

## 3. Pillar B — Contract Matrices, Sync/Async Unification & Monolith Splitting (-80k–120k Python LOC)

1. **Parametrize sync/async test twins**:
   - Introduce a shared `mode` (`"sync" | "async"`) fixture with `enter_context` / `settle` helpers across `test_driver.py` (2,479L), `test_proxy.py` (2,374L), `test_provider.py` (1,176L), `test_storage.py` (1,864L), `test_events.py`, and all 12 adapter suites.
2. **Consolidate the SQLSpec unit suite (`36,314 LOC` across 36 files)**:
   - Fold all 6 separate `adapters/test_{bigquery,databricks,datafusion,db2,spanner,sybase}_events.py` files (`2,126 LOC`) into data-driven cases in `AdapterContractCase` (`unit/extensions/sqlspec/adapters/test_adapter_contract.py`, 1,451 LOC)[^sqlspec-contract].
   - Fold repeated cross-adapter invariants across the 12 adapter suites (`14,175 LOC`) into `AdapterContractCase` (`statement_config` repeats in 9/12, `session` lifecycle in 9/12, `pool` in 8/12, `isolation` in 7/12, `arrow` in 6/12, `profile` in 6/12, `data_dictionary` in 5/12, `exception` in 5/12, `litestar`/`event`/`mark_closed`/`reconcil` in 4/12 each), saving **-4,000 to -6,000 LOC** and leaving per-adapter files strictly for vendor-specific behavior.
3. **Split top >2,300-LOC monoliths and absorb 49 tiny 1–3 test files (`9,743 LOC`)**:
   - `unit/framework/test_queue_backends_and_channels.py` (3,339 LOC, 64 tests)[^monolith-queues] -> parameterized `test_queue_backends.py` + `test_channels.py`.
   - `unit/testing/test_client.py` (3,234 LOC, 56 tests)[^monolith-client] -> split by transport (`http`, `ws`/`sse`, `di_overrides`).
   - `unit/db/adapters/oracle/test_driver.py` (3,120 LOC, 61 tests)[^monolith-oracle] -> split core driver vs sessionless/pool/notify/AQ suites.
   - `unit/extensions/fastapi/test_plugin.py` (2,844 LOC, 40 tests)[^monolith-fastapi] -> extract shared ASGI framework extension contract harness reusable with `unit/extensions/litestar/test_fastpath.py` (2,110 LOC).
   - `unit/extensions/sqlalchemy/test_{gcp_dialects,dialects}.py` (5,334 LOC combined) -> unify `_ProtocolFakeGCP*` doubles and parameterize SQL-compilation matrices.
   - `unit/db/driver/test_cloud_auth.py` (2,628 LOC) and `unit/db/dbapi/test_dbapi.py` (2,625 LOC) -> split by cloud vendor and parameterize PEP 249 compliance.

## 4. Pillar C — Rust Test Build Speed & Consolidation (71 -> 17 Binaries, -25k–40k LOC)

### 4.1 Exact Cargo Integration Binary Consolidation Plan (`82,622 LOC`)

| Crate Group | Current Binaries | Target Binaries | Link Steps Removed | Notes |
|---|---:|---:|---:|---|
| `vertebra-postgres` | 39 (`33,713 LOC`) | 1 (`tests/it/main.rs`) | -38 | Biggest local/CI link-time win |
| `vertebra-databricks` | 5 (`3,560 LOC`) | 1 (`tests/it/main.rs`) | -4 | Consolidate 5 test targets + helper |
| `vertebra-db`[^rs-db-cargo] | 5 (`1,101 LOC`) | 1 (`tests/it/main.rs`) | -4 | Replace 5 `[[test]]` entries with `#[cfg(feature = "...")] mod ...;` |
| 8 two-binary crates (`core`, `http`, `db2`, `mssql`, `mysql`, `sqlite`, `sybase`, `valkey`) | 16 (`31,251 LOC`) | 8 (`tests/it/main.rs` each) | -8 | Keep `mysql` `wire_conformance` gated by `#[cfg(feature = "test-server")]` |
| 6 single-binary crates (`bigquery`, `duckdb`, `oracle`, `redis`, `spanner`, `storage`) | 6 (`12,997 LOC`) | 6 | 0 | Already consolidated |
| **Total** | **71** | **17** | **-54** | **3–5x faster Rust integration builds** |

### 4.2 Shared Harness & Local Runner Parity

1. **Create `vertebra-test-support` dev-dependency crate**: Share wire-protocol frame builders, mock TCP/TLS/SCRAM/TDS/DRDA/TNS loopback servers, `proptest` generators, and a generic broker-pinning conformance macro that collapses **7,283 LOC** across 8 duplicated `broker_pinning_tests.rs` files by **-4,500 to -5,500 LOC**.
2. **Auto-detect `cargo nextest` in local `Makefile`** (`Makefile:232`)[^makefile]: `.github/workflows/ci.yml:785-821`[^ci-workflow] already runs `cargo nextest`; align `make rs-test` with automatic `cargo nextest` detection and `cargo test` fallback.

## 5. Pillar D — `pytest-xdist` Isolation, Polyglot Coverage Gates & Runners

### 5.1 Exact `pytest -n auto` Isolation Blockers to Remediate

CI (`ci.yml:541-543, 707-709`)[^ci-workflow] intentionally runs `integration/{db,extensions,embeddings}` serially because of concrete shared-state blockers verified across the suite:

1. **Infrastructure blockers**:
   - `integration/conftest.py:74-91, 160-177`[^integration-conftest]: `ConformanceGate` populates on xdist workers while `pytest_terminal_summary` reads on the controller (reporting 0 items), and `pytest_sessionfinish` fails any worker shard receiving 0 gated tests. Fix by aggregating on the controller via `pytest_runtest_logreport` and skipping per-worker sessionfinish gating when `hasattr(config, "workerinput")`.
   - `integration/conftest.py:191-449`[^integration-conftest]: Only PostgreSQL sets `xdist_postgres_isolation_level() -> "template"`; 11 other Docker DB services share one schema/container across workers. Add per-worker schema/table-prefix fixtures (`worker_id` + `uuid4` suffix).
   - `tests/conftest.py:182-186, 236-242`[^root-conftest]: xdist workers only sweep `_issued_shm_names`; audit and convert hardcoded SHM names to unique per-test names.
2. **Integration hardcoded-table and global-Django blockers**:
   - `integration/db/test_driver_conformance.py:142-320, 1010-1071, 1134-1197`[^db-conformance]: `vtb_conformance_items`, `vtb_conformance_types`.
   - `integration/db/test_oracle_native.py`[^oracle-native-int]: `vtb_ora_native_{vec,ret,pipe,pipe_async,tstz}`, `vtb_ora_sync_sc_uniq`, `vtb_ora_pool_reset_{dml,abandon,lock}`, `vtb_ora_async_pool_sc_dml`, `vtb_ora_q_{jobs,leases,keys}` (`L930-992`), and AQ queues `VTB_AQ_{NATIVE,LIVENESS}_{QT,Q}`.
   - `integration/db/test_{mssql,mysql,db2,sybase}_native.py`: Hardcoded `vtb_live_*` table/proc names.
   - `integration/extensions/test_django_mssql_live.py:37-108, 226, 264`[^django-mssql-int]: Global `django.setup()` + `@functools.cache` pinning `vtb_dj_mssql_*` tables and `idx_vtb_dj_mssql_item_tag`; `test_gcp_emulators_live.py:50-59` also calls global `django.setup()`.
   - `integration/extensions/test_db2_sybase_extensions_live.py:487-488`: `vtb_ext_db2_{events,sessions}`.
   - `integration/extensions/test_multiprocess_pool_sharing.py:195-909`[^mp-pool-int]: `work_log`, `bind_key="shared"`, and `mp_{postgres,mysql}_work_log` (`L862, 865, 909`).
3. **Unit-suite global-state blockers**:
   - 9 files invoke `django.setup()` / `settings.configure()` (`unit/extensions/django/test_{bigquery_backend,duckdb_backend,mssql_backend,orm,plugin,spanner_backend,tasks}.py`, `unit/agent/mcp/test_routes.py`, `unit/cli/test_plugin_registry.py`); 4 files directly mutate `os.environ` (`unit/extensions/broker/test_lease_broker.py:139-140`[^lease-broker-unit] pops without restoring; `spanner/_doubles.py:1481`, `test_runtime_tuning.py:488`, `litestar/test_plugin.py:352` manually restore); 1 file calls `os.chdir()` (`unit/cli/test_cli_js.py`). Convert to `monkeypatch` / isolated `override_settings` fixtures.

### 5.2 Polyglot Coverage Gates, Runner Fixes & Blind-Spot Remediation

1. **Enable branch and polyglot coverage gates**:
   - Python (`pyproject.toml:571-582`)[^pyproject-cov]: Add `branch = true` and `parallel = true` to `[tool.coverage.run]` with ratcheted `fail_under` (85% line / 75% branch globally; 90% on `extensions/sqlspec/driver/` and `native.py`) enforced on the main CI matrix (not only an un-gated 3.14 canary).
   - Rust: Add `make rs-coverage` (`cargo llvm-cov --workspace --lcov`) with crate-level thresholds.
   - TypeScript (`src/ts/vertebra-client/package.json`)[^ts-package]: Add `vitest.config.ts` + `@vitest/coverage-v8` (`lines: 85, branches: 80`) and `make ts-coverage`.
2. **Fix `Makefile:238-375` runners**[^makefile]:
   - Mirror `ci.yml:707-709`[^ci-workflow]'s 2-stage split in `make py-test` (`-n auto --dist loadscope` for `unit` + `integration/{server,agent,framework}`; serial for `integration/{db,extensions,embeddings}` until Section 5.1 isolation lands).
   - Collapse the 12 duplicated `<engine>-test` targets (where `postgres-test` runs 0 Python tests, none run `sqlspec/adapters/test_<engine>.py`, and `bigquery`/`spanner`/`datafusion` targets are missing) into one metadata-driven `%-test` rule covering Rust + stubtest + DB unit + SQLSpec adapter + SQLAlchemy dialect suites.
3. **Close verified low-coverage modules & add property/perf verification**:
   - Lowest-coverage Python modules (Dec 13 `coverage.xml` baseline; refresh with `--cov-branch` once `LeaseBroker` SHM fallback lands): `build/` (`spa.py` 15.7%, `standalone.py` 28.0%, `_orchestrator.py` 36.6%, `codegen/_watch.py` 23.8% — 3,061 missed stmts), `sqlspec` (`postgres/events.py` 43.2%, `litestar.py` 55.3%, `oracle/events.py` 59.6%, `bigquery/core.py` 64.8% — 4,591 missed stmts), `agent/mcp/proxy.py` (60.4%), `framework/queues/backends.py` (49.4%), `db/adapters/postgres/arrow.py` (27.5%), and restricted-SHM fallback paths.
   - Add `hypothesis` / `proptest` equivalence tests (parameter rebinding, identifier quoting, Rust wire encoding vs `msgspec`) and a CI microbenchmark gate for `provide_session()`, `select_one(Struct)`, `execute(return_format="json_bytes")`, and `SQLSpecPlugin` request overhead.

[^root-conftest]: `src/py/tests/conftest.py`
[^unit-conftest]: `src/py/tests/unit/conftest.py`
[^integration-conftest]: `src/py/tests/integration/conftest.py`
[^pyproject-cov]: `pyproject.toml`
[^makefile]: `Makefile`
[^ci-workflow]: `.github/workflows/ci.yml`
[^sqlspec-doubles]: `src/py/tests/unit/extensions/sqlspec/_doubles.py`
[^sqlspec-adapter-doubles]: `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py`
[^sqlspec-contract]: `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::AdapterContractCase`
[^db-conformance]: `src/py/tests/integration/db/test_driver_conformance.py`
[^oracle-native-int]: `src/py/tests/integration/db/test_oracle_native.py`
[^django-mssql-int]: `src/py/tests/integration/extensions/test_django_mssql_live.py`
[^mp-pool-int]: `src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py`
[^lease-broker-unit]: `src/py/tests/unit/extensions/broker/test_lease_broker.py`
[^rs-db-cargo]: `src/rs/vertebra-db/Cargo.toml`
[^ts-package]: `src/ts/vertebra-client/package.json`
[^monolith-queues]: `src/py/tests/unit/framework/test_queue_backends_and_channels.py`
[^monolith-client]: `src/py/tests/unit/testing/test_client.py`
[^monolith-oracle]: `src/py/tests/unit/db/adapters/oracle/test_driver.py`
[^monolith-fastapi]: `src/py/tests/unit/extensions/fastapi/test_plugin.py`
