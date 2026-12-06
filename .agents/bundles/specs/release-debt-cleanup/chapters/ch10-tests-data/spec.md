---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch10-tests-data
parent_flow: release-debt-cleanup
title: "Database and Extension Tests"
description: "Delete tombstone, structure-pin, and private-detail tests, parametrize twins, share doubles, and move src/py/tests/unit/{db,extensions}/ into a layout that mirrors the source packages."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch03-data-plane
  - ch04-db-adapters
  - ch05-sqlspec
  - ch06-host-frameworks
replan_trigger: null
plan_revision: 1
plan_commit: 83450587
current_task: ch10-tests-data:t01
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified: []
tags:
  - cleanup
  - tests
  - pytest
  - test-layout
  - database
  - extensions
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
  - id: test-strength
    resource: .agents/skills/review-core/references/test-strength.md
    title: "Strong and weak test criteria"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix with cited test source paths"
  - id: makefile
    resource: Makefile
    title: "Engine test targets that name test files"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Fast Chapter Gate rules"
  - id: native-drivers
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Planned driver wheels that add db unit tests"
---

# Database and Extension Tests (`ch10-tests-data`)

<!-- truth: start -->
- Scope is `src/py/tests/unit/db/` (49 files, about 68K lines) and `src/py/tests/unit/extensions/` (36 files, about 54K lines) [^scout].
- Chapters 3 to 6 already delete the tests of guards they remove. This chapter handles the rest [^root-spec].
- Tombstone tests, runtime structure pins, and private executor pins are deleted. Behavior tests on the same code stay [^test-strength].
- Tests that read source text, an AST, or repository files are collected into `db/test_import_boundaries.py` and `extensions/test_import_boundaries.py` [^scout].
- Deleting the style and tombstone scanners in those two files is task `t30`, blocked on PA-26. Import-boundary gates stay either way [^root-spec].
- About 121 sync/async twin pairs merge into `mode`-parametrized tests through `tests.unit.db._doubles.settle` [^scout].
- Twelve pipeline exit copies become one scenario module, `db/_pipeline_contract.py`, run by six thin engine tests.
- Repeated doubles live once in `db/_doubles.py`, `db/adapters/<engine>/_doubles.py`, and `extensions/sqlspec/_doubles.py`. No test imports another `test_*.py` module.
- Engine tests mirror `vertebra/db/adapters/<engine>/` as `tests/unit/db/adapters/<engine>/test_<module>.py`. Redis and Valkey share `db/adapters/redis_valkey/`.
- Extension tests mirror `vertebra/extensions/<package>/` as `tests/unit/extensions/<package>/test_<module>.py`.
- Every new test directory has an `__init__.py`, so `extensions/django/` cannot shadow the `django` package.
- Each move task updates the Makefile, `polyglot-test-matrix.md`, and other bundle references to its files in the same commit [^makefile] [^test-matrix].
- Logic cuts run first, on current file names. Moves run last, in sequence, because they share reference files.
- `native-drivers-expansion` plans its new unit tests in the per-engine layout after task `t49` [^native-drivers].
<!-- truth: end -->

## 1. Specification, Context & Provenance

The db and extension unit suites hold 2,125 tests. The scout estimates 20 to 25 percent are low signal by count [^scout]. Most of that is structural: removed-name tombstones, `__slots__` and base-class pins, and private executor identity checks. A further 229 tests are sync/async or per-engine copies. Eight grab-bag files mix unrelated subjects, and the flat layout does not match the source packages.

### 1.1 Chapter Scope & Deliverables

- Deleted tombstone, structure-pin, private-detail, and stale defensive-branch tests (`t01` to `t10`).
- Event-based waits and a unique SHM name in place of wall-clock ordering and a fixed segment (`t11`, `t12`).
- Shared doubles and the `settle` helper (`t13` to `t15`).
- One pipeline exit contract, parametrized twins, and an engine-parametrized SQLSpec adapter contract file (`t16` to `t26`).
- Subject names in place of ticket labels (`t27`).
- Source scanners collected in two files (`t28`, `t29`); PA-26 deletions (`t30`, blocked).
- The mirrored directory layout with references updated (`t31` to `t48`).
- `native-drivers-expansion` test paths and the test matrix layout section (`t49`, `t50`).

### 1.2 Code Analysis & Seam Summary

| Seam | Location | Use in this chapter |
| --- | --- | --- |
| Cross-module doubles | `tests.unit.db.postgres_ports`, `oracle_test_doubles`, `postgres_data_peers`, `postgres_notification_harness` | Imported by 11 db files and 3 extension files; moved, not rewritten. |
| Doubles imported from test modules | `test_spanner.py`, `test_bigquery.py`, `test_sqlspec_vtb_stacks.py`, `test_db_capabilities_and_purity_gates.py` | Hoisted out first so file moves cannot break importers (`t13` to `t15`). |
| Pytest package roots | `pyproject.toml` `pythonpath = [".", "src/py"]`; `src/py/tests/__init__.py` exists | Tests import as `tests.unit...`; new directories need `__init__.py`. |
| Makefile engine targets | `sqlite-test`, `duckdb-test`, `mysql-test`, `mssql-test`, `oracle-test`, `redis-test`, `valkey-test` | Name test files directly; switch to engine directories [^makefile]. |
| Makefile text pin | `src/py/tests/unit/test_bench_infrastructure.py` greps `make -n oracle-test` output | Updated by `t34` if ch11 has not removed it. |
| CI | `.github/workflows/ci.yml` runs `pytest -n auto --dist loadscope src/py/tests/unit` | No file paths; new modules change xdist grouping only. |
| Bundle references | `polyglot-test-matrix.md` (42 path citations) and seven other knowledge files | Updated by the move task for each file [^test-matrix]. |

The baseline run of `test_mysql_driver.py` fails 46 tests with `SyncMySQLClient.__new__() got an unexpected keyword argument 'tls_profile'`. That is a stale debug build, not a test defect. Run `make dev` before the first task.

## 2. Requirements, Concrete Contracts & Architecture

This chapter implements R7 and the test parts of R3, R4, R6, and R9 from the root spec [^root-spec].

### 2.1 Cut Rules

- **Tombstones.** Delete tests and assertion lines that only check a removed name stays removed: `assert not hasattr(module, "<old>")`, `pytest.raises(ImportError)` on a deleted import, and removed-symbol tables.
- **Structure pins.** Delete runtime `"__slots__" in cls.__dict__`, `assert not hasattr(obj, "__dict__")`, TypedDict key-set equality, and `issubclass(ours, upstream_base)` when a behavior test already passes the object through the upstream API.
- **Export checks.** Replace `getattr(pkg, name) is not None` loops with identity against the defining module, or delete them when an import test covers the name.
- **Private pins.** Delete assertions on `_cache_hit_state`, `_cache_hit_executor`, `_stmt_cache_enabled`, `_BrokerLeasePlan`, and `_pending_session_attrs`. Assert observable call or release counts instead.
- **Defensive branches.** Delete a defensive-branch test only when its production guard is gone.
- **Source scanners.** A test that reads source text, an AST, `inspect.getsource`, or a repository file is a scanner. Logic-cut tasks never delete scanners. `t28` and `t29` collect them; `t30` deletes the PA-26 set.
- **Mixed tests.** Delete only the pin lines and keep the behavior assertions.

### 2.2 Twin and Double Rules

- A `test_sync_<x>`/`test_async_<x>` pair merges into one `@pytest.mark.anyio` test `test_<x>` parametrized over `mode` when the bodies differ only in `await`, `with`/`async with`, and the class.
- The merged body picks the class from a mapping keyed by `mode` and passes results through `settle(mode, value)`. `settle` branches on `mode`, never on `inspect.isawaitable`.
- Pairs whose assertions differ stay separate.
- A double used by more than one file lives in a `_doubles.py` module with `__all__` and docstrings. Fixtures shared inside one directory live in its `conftest.py`.

### 2.3 Target Layout

| Path | Contents |
| --- | --- |
| `db/_doubles.py`, `db/_pipeline_contract.py` | Shared broker, lease, awaitable, reader, and conformer doubles; `settle`; pipeline exit scenarios. |
| `db/adapters/<engine>/test_<module>.py` | `postgres`, `oracle`, `spanner`, `mysql`, `mssql`, `sqlite`, `duckdb`, `bigquery`, `datafusion`, and `redis_valkey`, each with `_doubles.py` or `conftest.py` when needed. |
| `db/driver/`, `db/dialer/`, `db/dbapi/` | Capabilities, contracts, lease, cloud auth, errors; Cloud SQL/AlloyDB, AWS, Azure, retry; DB-API. |
| `db/test_{arrow,rls,cdc,registry,import_boundaries}.py` | Mirrors of `vertebra/db/*.py` plus the db scanner file. |
| `db/test_{conformance_gate,postgres_zero_skip_gate,optional_driver_wheels,vector_wire_codecs}.py` | Unchanged keep-list files. |
| `extensions/sqlspec/` and `extensions/sqlspec/adapters/` | Driver, cache hit, data dictionary, events, Arrow, stacks, proxy, provider, ADK, reconcile, storage, config generics; one file per engine plus `test_adapter_contract.py`. |
| `extensions/{sqlalchemy,alchemy,broker}/` | Dialects, async adapter, types, Alembic, pool, GCP dialects; cache, storage, exports; transport, SHM broker, lease broker. |
| `extensions/{django,fastapi,flask,starlette,litestar,grpc,apex}/` | Host plugin suites; Django split by module. |
| `extensions/test_import_boundaries.py` | Extension scanner file. |

Three misplaced files leave `extensions/`: `test_codegen_suite.py` to `unit/build/codegen/` (it tests `vertebra.build.codegen`, and ch11 moves `unit/codegen/` there), `test_vite_and_docs_portal.py` to `unit/framework/`, and `test_worker_lanes.py` to `unit/server/test_lanes.py`. Channel bus tests go to `unit/framework/test_channels.py`.

### 2.4 Keep List

- `raises(ValueError|TypeError)` on config, DSN, identifier, TLS, and credential input.
- `MissingDependencyError` tests that set `sys.modules[...] = None`.
- Subprocess lazy-import tests, such as `test_vertebra_db_lazy_cloud_dialer_resolution_in_fresh_interpreter`. They guard the import-time budget.
- Import-boundary gates: `test_vertebra_db_ast_upward_import_boundary_gate`, the engine purity gate and its negative cases, `test_dbapi_source_has_no_forbidden_imports`, and the SQLSpec import-hygiene gates named in `t29`.
- Permanent boundary gates with no lint replacement: the no-`to_thread` gates on the Postgres and DuckDB adapters, `test_cargo_manifests_exclude_unconditional_gcp_and_tonic_dependencies` (wheel isolation), and `test_cursor_out_bind_no_dbapi_import_in_crate`. `t28` files them as kept gates.
- `test_conformance_gate.py`, `test_postgres_zero_skip_gate.py`, `test_optional_driver_wheels.py`, and `test_vector_wire_codecs.py`.
- Fakes in `postgres_ports.py` and `oracle_test_doubles.py`. Access to `cluster._conn` reaches the double, not production code.
- Capability-protocol `isinstance` tests such as `test_capability_protocols_runtime_isinstance_and_sqlite_negative_checks`.
- Real multi-process SHM tests such as `test_async_broker_cross_process_wake_via_named_shm`.
- `pytest.skip` and `importorskip` calls that carry a dependency reason.

### 2.5 Non-Goals / Out-of-Scope

- Splitting single tests whose names contain `_and_`. The root spec lists this as a non-goal.
- Rewriting the 194 tests over 80 lines beyond what twin merges and pin cuts already change.
- A general audit of `assert ... is not None` outside export checks. The scout did not report it as a finding; ch12 may lint it.
- `asyncio.sleep` calls inside fakes that simulate latency, and deadline-bound polls. They are not ordering waits.
- Defensive-branch tests whose production guard still exists.
- Merging moved files with existing ch11 files under `build/codegen/`, `framework/`, and `server/`. ch11 appends to the files this chapter creates there.
- Adding lint rules. That is ch12.

### 2.6 Failure Modes / Invariants

- Total collected tests change only by deleted tests and parametrize expansion. Every move task compares collect-only counts before and after.
- A new directory without `__init__.py` can put `extensions/` on `sys.path` and shadow `django`, `flask`, or `litestar`. Every move task adds the file first.
- xdist `--dist loadscope` groups by module. A split can separate tests that shared a module-scoped server; the fixture moves to `conftest.py` and keeps its scope.
- A Makefile target that names a moved file breaks `make <engine>-test`. The move and the Makefile edit land in one commit.
- If ch03 to ch06 already deleted or renamed a test named here, the worker follows the current file and notes it in the commit message.

## 3. Documentation & OKF Knowledge Plan

| Target | Task | Change |
| --- | --- | --- |
| `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` | `t31` to `t48`, `t50` | Source paths per move; layout section at the end [^test-matrix]. |
| `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` | `t40` to `t42` | Moved db test paths. |
| `.agents/bundles/knowledge/decisions/adr-002-two-tier-shm-database-and-arrow-data-plane.md` | `t42` | Capabilities test path. |
| `.agents/bundles/knowledge/decisions/adr-005-persistent-object-store-ttl-envelopes.md` | `t48` | Litestar plugin test path. |
| `.agents/bundles/knowledge/domains/extensions/oracle-apex.md` | `t48` | APEX test path. |
| `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` | `t44` to `t47` | Extension test paths. |
| `.agents/bundles/knowledge/domains/data/postgres-limitations.md` | `t32`, `t44` | Postgres test names. |
| `.agents/bundles/product/product-guidelines.md` | `t47` | Drop-in names test path. |
| `.agents/bundles/research/upstream-sqlspec-direct-arrow-write.md` | `t46` | Storage test path. |
| `.agents/bundles/specs/native-drivers-expansion/**` | `t49` | Per-engine test paths [^native-drivers]. |
| `CHANGELOG.md` | `t30` | One internal line when PA-26 is approved. Test moves get no entry. |

`.agents/bundles/log.md` keeps its historical paths.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R7 delete low-signal tests | `t01` to `t12`, `t30` |
| R7 parametrize twins | `t16` to `t26` |
| R7 mirror source layout | `t28`, `t29`, `t31` to `t48` |
| R3 one implementation | `t13` to `t16`, `t22`, `t25`, `t26` |
| R4 dead code removal | `t10`, `t13`, `t14`, `t15` |
| R6 file size | `t33` to `t48` |
| R9 docs in step | `t31` to `t50` |

## 5. Implementation Plan

- [ ] ch10-tests-data:t01 — Delete core db tombstone and structure-pin tests (tasks/t01-core-db-pins.md)
- [ ] ch10-tests-data:t02 — Delete engine db tombstone and structure-pin tests (tasks/t02-engine-db-pins.md)
- [ ] ch10-tests-data:t03 — Delete Postgres tombstone and structure-pin tests (tasks/t03-postgres-db-pins.md)
- [ ] ch10-tests-data:t04 — Delete relational SQLSpec adapter structure pins (tasks/t04-sqlspec-relational-pins.md)
- [ ] ch10-tests-data:t05 — Delete remaining SQLSpec structure-pin tests (tasks/t05-sqlspec-other-pins.md)
- [ ] ch10-tests-data:t06 — Delete data-plane extension tombstones and pins (tasks/t06-ext-dataplane-pins.md)
- [ ] ch10-tests-data:t07 — Delete host-framework extension structure pins (tasks/t07-host-framework-pins.md)
- [ ] ch10-tests-data:t08 — Replace SQLSpec cache-hit executor identity pins (tasks/t08-sqlspec-private-pins.md)
- [ ] ch10-tests-data:t09 — Replace broker lease private-detail pins (tasks/t09-lease-private-pins.md)
- [ ] ch10-tests-data:t10 — Remove tests of deleted defensive branches (tasks/t10-defensive-branch-residue.md)
- [ ] ch10-tests-data:t11 — Replace wall-clock waits in db tests (tasks/t11-db-wallclock-waits.md)
- [ ] ch10-tests-data:t12 — Fix fixed SHM name and extension waits (tasks/t12-ext-shm-name-and-waits.md)
- [ ] ch10-tests-data:t13 — Hoist shared db doubles into one module (tasks/t13-shared-db-doubles.md)
- [ ] ch10-tests-data:t14 — Move engine doubles out of test modules (tasks/t14-engine-doubles-out-of-tests.md)
- [ ] ch10-tests-data:t15 — Hoist shared SQLSpec doubles into one module (tasks/t15-sqlspec-doubles.md)
- [ ] ch10-tests-data:t16 — Share one pipeline exit contract across engines (tasks/t16-pipeline-exit-contract.md)
- [ ] ch10-tests-data:t17 — Parametrize MySQL, MSSQL, and OLAP twin tests (tasks/t17-twins-mysql-mssql.md)
- [ ] ch10-tests-data:t18 — Parametrize SQLite and DuckDB twin tests (tasks/t18-twins-sqlite-duckdb.md)
- [ ] ch10-tests-data:t19 — Parametrize DB-API, BigQuery, and Spanner twins (tasks/t19-twins-dbapi-gcp.md)
- [ ] ch10-tests-data:t20 — Parametrize Oracle twin tests (tasks/t20-twins-oracle.md)
- [ ] ch10-tests-data:t21 — Parametrize Postgres twin tests (tasks/t21-twins-postgres.md)
- [ ] ch10-tests-data:t22 — Parametrize Redis and Valkey twin tests (tasks/t22-twins-redis-valkey.md)
- [ ] ch10-tests-data:t23 — Parametrize SQLSpec dispatch and cache-hit twins (tasks/t23-twins-sqlspec-dispatch.md)
- [ ] ch10-tests-data:t24 — Parametrize remaining extension twin tests (tasks/t24-twins-extensions-rest.md)
- [ ] ch10-tests-data:t25 — Share SQLSpec adapter registration and error contracts (tasks/t25-adapter-contract-registry.md)
- [ ] ch10-tests-data:t26 — Share SQLSpec ADK store and reconcile contracts (tasks/t26-adapter-contract-adk-reconcile.md)
- [ ] ch10-tests-data:t27 — Rename ticket and version labels in tests (tasks/t27-stale-test-labels.md)
- [ ] ch10-tests-data:t28 — Collect db source scanners into one file (tasks/t28-collect-db-scanners.md)
- [ ] ch10-tests-data:t29 — Collect extension source scanners into one file (tasks/t29-collect-ext-scanners.md)
- [ ] ch10-tests-data:t30 — Delete style and tombstone source scanners, blocked on PA-26 (tasks/t30-pa26-delete-style-scanners.md)
- [ ] ch10-tests-data:t31 — Move Postgres doubles into the engine directory (tasks/t31-move-postgres-doubles.md)
- [ ] ch10-tests-data:t32 — Move and merge Postgres test files (tasks/t32-move-postgres-files.md)
- [ ] ch10-tests-data:t33 — Split Postgres query and driver test files (tasks/t33-split-postgres-queries-driver.md)
- [ ] ch10-tests-data:t34 — Split Oracle tests into the engine directory (tasks/t34-move-oracle.md)
- [ ] ch10-tests-data:t35 — Split Spanner tests into the engine directory (tasks/t35-move-spanner.md)
- [ ] ch10-tests-data:t36 — Split MySQL and MSSQL tests into engine directories (tasks/t36-move-mysql-mssql.md)
- [ ] ch10-tests-data:t37 — Split SQLite and DuckDB tests into engine directories (tasks/t37-move-sqlite-duckdb.md)
- [ ] ch10-tests-data:t38 — Move BigQuery and Redis/Valkey tests into directories (tasks/t38-move-bigquery-redis-valkey.md)
- [ ] ch10-tests-data:t39 — Dissolve the enterprise OLAP grab-bag test file (tasks/t39-dissolve-olap-file.md)
- [ ] ch10-tests-data:t40 — Split dialer and cloud-auth tests by module (tasks/t40-move-dialers-cloud-auth.md)
- [ ] ch10-tests-data:t41 — Dissolve channels and Postgres data-plane grab-bags (tasks/t41-dissolve-channels-dataplane.md)
- [ ] ch10-tests-data:t42 — Move capability, registry, contract, and DB-API tests (tasks/t42-move-capabilities-contracts-dbapi.md)
- [ ] ch10-tests-data:t43 — Split the relational SQLSpec suite per engine (tasks/t43-split-sqlspec-relational.md)
- [ ] ch10-tests-data:t44 — Fold BigQuery, Spanner, Postgres, Oracle SQLSpec tests (tasks/t44-split-sqlspec-cloud-pg-oracle.md)
- [ ] ch10-tests-data:t45 — Split SQLSpec dispatch, stacks, proxy, and provider tests (tasks/t45-split-sqlspec-core.md)
- [ ] ch10-tests-data:t46 — Split SQLAlchemy, alchemy, and storage extension tests (tasks/t46-split-sqlalchemy-alchemy-storage.md)
- [ ] ch10-tests-data:t47 — Move broker tests and dissolve GCP and drop-in files (tasks/t47-split-broker-gcp-dropin.md)
- [ ] ch10-tests-data:t48 — Move host-framework tests and misplaced files (tasks/t48-move-host-frameworks-misplaced.md)
- [ ] ch10-tests-data:t49 — Point native-drivers-expansion at the engine layout (tasks/t49-native-drivers-test-paths.md)
- [ ] ch10-tests-data:t50 — Document the db and extension test layout (tasks/t50-docs-test-layout.md)

### Execution Order

- `t01` to `t07` touch disjoint files and can run in any order.
- `t08` to `t27` chain through `depends_on` wherever they share a file.
- `t28` and `t29` collect scanners before any move. `t30` depends on them, and no move depends on `t30`.
- `t31` to `t50` run in sequence because each move edits `polyglot-test-matrix.md`.

### Before the First Task

```bash
make dev
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q | tail -1
```

Record the collected count in the first commit message. Move tasks compare against the count left by the last logic task.

### Fast Chapter Gate

Each command finishes under 60 seconds; collection of both directories takes about 8 seconds [^workflow].

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync ruff format --check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
make -n sqlite-test duckdb-test mysql-test mssql-test oracle-test redis-test valkey-test > /dev/null
```

Each task adds its own targeted `pytest ... -q --tb=short -n auto` command. The full unit suite runs only at `/flow:finish`.

## 6. Current State & Remaining Plan Snapshot

The chapter is planned with 50 tasks; none has started. Task `t30` is blocked until PA-26 is approved. Execution waits for `ch03-data-plane`, `ch04-db-adapters`, `ch05-sqlspec`, and `ch06-host-frameworks` to complete.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix with cited test source paths.
[^makefile]: `Makefile` — Engine test targets that name test files.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Fast Chapter Gate rules.
[^native-drivers]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Planned driver wheels that add db unit tests.
