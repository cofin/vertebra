---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch10-tests-data
parent_flow: release-debt-cleanup
title: "Database and Extension Tests"
description: "Delete tombstone, structure-pin, and private-detail tests, parametrize twins, share doubles, and move src/py/tests/unit/{db,extensions}/ into a layout that mirrors the source packages."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch03-data-plane
  - ch04-db-adapters
  - ch05-sqlspec
  - ch06-host-frameworks
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
current_task: ch10-tests-data:t50
last_verified_checkpoint: bc69d87d
last_reviewed_commit: bc69d87d
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T03:50:00Z" }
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
- PA-26 is approved: task `t30` deletes the style and tombstone scanners while keeping all import-boundary gates, including `test_sqlspec_package_uses_public_driver_and_result_seams` and the `sqlspec.adapters` import ban [^root-spec].
- About 121 sync/async twin pairs merge into `mode`-parametrized tests through `tests.unit.db._doubles.settle` [^scout].
- Twelve pipeline exit copies become one scenario module, `db/_pipeline_contract.py`, run by six thin engine tests.
- Repeated doubles live once in `db/_doubles.py`, `db/adapters/<engine>/_doubles.py`, and `extensions/sqlspec/_doubles.py`. No test imports another `test_*.py` module.
- Engine tests mirror `vertebra/db/adapters/<engine>/` as `tests/unit/db/adapters/<engine>/test_<module>.py`. Redis and Valkey share `db/adapters/redis_valkey/`.
- Extension tests mirror `vertebra/extensions/<package>/` as `tests/unit/extensions/<package>/test_<module>.py`.
- Every new test directory has an `__init__.py`, so `extensions/django/` cannot shadow the `django` package.
- Each move task updates the Makefile, `polyglot-test-matrix.md`, and other bundle references to its files in the same commit [^makefile] [^test-matrix].
- Logic cuts run first on current file names. Move batches (`t31` to `t37`) run last in sequence because they share reference files.
- `native-drivers-expansion` aligns directly to the post-cleanup layout in `plan_revision: 4`; task `t49` verifies zero remaining flat-path references [^native-drivers].
<!-- truth: end -->

## 1. Specification, Context & Provenance

The db and extension unit suites hold 2,125 tests. The scout estimates 20 to 25 percent are low signal by count [^scout]. Most of that is structural: removed-name tombstones, `__slots__` and base-class pins, and private executor identity checks. A further 229 tests are sync/async or per-engine copies. Eight grab-bag files mix unrelated subjects, and the flat layout does not match the source packages.

### 1.1 Chapter Scope & Deliverables

- Deleted tombstone, structure-pin, private-detail, and stale defensive-branch tests (`t01` to `t03`, `t08` to `t10`).
- Event-based waits and a unique SHM name in place of wall-clock ordering and a fixed segment (`t11`, `t12`).
- Shared doubles and the `settle` helper (`t13` to `t15`).
- One pipeline exit contract, parametrized twins, and an engine-parametrized SQLSpec adapter contract file (`t16` to `t19`, `t25`, `t26`).
- Subject names in place of ticket labels (`t27`).
- Source scanners collected in two files (`t28`, `t29`) and PA-26 style/tombstone deletions (`t30`).
- The mirrored directory layout with references updated (`t31` to `t37`).
- `native-drivers-expansion` flat-path verification and the test matrix layout section (`t49`, `t50`).

### 1.2 Code Analysis & Seam Summary

| Seam | Location | Use in this chapter |
| --- | --- | --- |
| Cross-module doubles | `tests.unit.db.postgres_ports`, `oracle_test_doubles`, `postgres_data_peers`, `postgres_notification_harness` | Imported by 11 db files and 3 extension files; moved, not rewritten. |
| Doubles imported from test modules | `test_spanner.py`, `test_bigquery.py`, `test_sqlspec_vtb_stacks.py`, `test_db_capabilities_and_purity_gates.py` | Hoisted out first so file moves cannot break importers (`t13` to `t15`). |
| Pytest package roots | `pyproject.toml` `pythonpath = [".", "src/py"]`; `src/py/tests/__init__.py` exists | Tests import as `tests.unit...`; new directories need `__init__.py`. |
| Makefile engine targets | `sqlite-test`, `duckdb-test`, `mysql-test`, `mssql-test`, `oracle-test`, `redis-test`, `valkey-test` | Name test files directly; switch to engine directories [^makefile]. |
| Makefile text pin | `src/py/tests/unit/test_bench_infrastructure.py` greps `make -n oracle-test` output | Updated by `t32` if ch11 has not removed it. |
| CI | `.github/workflows/ci.yml` runs `pytest -n auto --dist loadscope src/py/tests/unit` | No file paths; new modules change xdist grouping only. |
| Bundle references | `polyglot-test-matrix.md` (42 path citations) and seven other knowledge files | Updated by the move batch for each file [^test-matrix]. |

The baseline run of `test_mysql_driver.py` fails 46 tests with `SyncMySQLClient.__new__() got an unexpected keyword argument 'tls_profile'`. That is a stale debug build, not a test defect. Run `make dev` before the first task.

## 2. Requirements, Concrete Contracts & Architecture

This chapter implements R7 and the test parts of R3, R4, R6, and R9 from the root spec [^root-spec].

### 2.1 Cut Rules

- **Tombstones.** Delete tests and assertion lines that only check a removed name stays removed: `assert not hasattr(module, "<old>")`, `pytest.raises(ImportError)` on a deleted import, and removed-symbol tables.
- **Structure pins.** Delete runtime `"__slots__" in cls.__dict__`, `assert not hasattr(obj, "__dict__")`, TypedDict key-set equality, and `issubclass(ours, upstream_base)` when a behavior test already passes the object through the upstream API.
- **Export checks.** Replace `getattr(pkg, name) is not None` loops with identity against the defining module, or delete them when an import test covers the name.
- **Private pins.** Delete assertions on `_cache_hit_state`, `_cache_hit_executor`, `_stmt_cache_enabled`, `_BrokerLeasePlan`, and `_pending_session_attrs`. Assert observable call or release counts instead.
- **Defensive branches.** Delete a defensive-branch test only when its production guard is gone.
- **Source scanners.** A test that reads source text, an AST, `inspect.getsource`, or a repository file is a scanner. Logic-cut tasks never delete scanners. `t28` and `t29` collect them; `t30` deletes the PA-26 set while keeping every import-boundary gate.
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
| `db/adapters/<engine>/test_<module>.py` | `postgres`, `oracle`, `spanner`, `mysql`, `mssql`, `sqlite`, `duckdb`, `bigquery`, `datafusion`, and `redis_valkey`, each with `__init__.py` plus `_doubles.py` or `conftest.py` when needed. |
| `db/driver/`, `db/dialer/`, `db/dbapi/` | Capabilities, contracts, lease, cloud auth, errors; Cloud SQL/AlloyDB, AWS, Azure, retry; DB-API. |
| `db/test_{arrow,rls,cdc,registry,import_boundaries}.py` | Mirrors of `vertebra/db/*.py` plus the db scanner file. |
| `db/test_{conformance_gate,postgres_zero_skip_gate,optional_driver_wheels,vector_wire_codecs}.py` | Unchanged keep-list files. |
| `extensions/sqlspec/` and `extensions/sqlspec/adapters/` | Driver, cache hit, data dictionary, events, Arrow, stacks, proxy, provider, ADK, reconcile, storage, config generics; one file per engine plus `test_adapter_contract.py`. |
| `extensions/{sqlalchemy,alchemy,broker}/` | Dialects, async adapter, types, Alembic, pool, GCP dialects; cache, storage, exports; transport, SHM broker, lease broker. |
| `extensions/{django,fastapi,flask,starlette,litestar,grpc,apex}/` | Host plugin suites; Django split by module; Litestar split by module (`plugin`, `autowire`, `frontend`, `email`, `mcp`, `queues`, `security`). |
| `extensions/test_import_boundaries.py` | Extension scanner file. |

Three misplaced files leave `extensions/`: `test_codegen_suite.py` to `unit/build/codegen/` (it tests `vertebra.build.codegen`, and ch11 moves `unit/codegen/` there), `test_vite_and_docs_portal.py` to `unit/framework/`, and `test_worker_lanes.py` to `unit/server/test_lanes.py`. Channel bus tests go to `unit/framework/test_channels.py`.

### 2.4 Keep List

- `raises(ValueError|TypeError)` on config, DSN, identifier, TLS, and credential input.
- `MissingDependencyError` tests that set `sys.modules[...] = None`.
- Subprocess lazy-import tests, such as `test_vertebra_db_lazy_cloud_dialer_resolution_in_fresh_interpreter`. They guard the import-time budget.
- Import-boundary gates: `test_vertebra_db_ast_upward_import_boundary_gate`, the engine purity gate and its negative cases, `test_dbapi_source_has_no_forbidden_imports`, `test_sqlspec_package_uses_public_driver_and_result_seams`, the `sqlspec.adapters` import ban from `test_core_adapter_data_dictionaries_slots_bases_and_import_hygiene`, and the remaining SQLSpec import-hygiene gates named in `t29`.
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
| `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` | `t31` to `t37`, `t50` | Source paths per move; layout section at the end [^test-matrix]. |
| `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` | `t34` | Moved db test paths. |
| `.agents/bundles/knowledge/decisions/adr-002-two-tier-shm-database-and-arrow-data-plane.md` | `t34` | Capabilities test path. |
| `.agents/bundles/knowledge/decisions/adr-005-persistent-object-store-ttl-envelopes.md` | `t37` | Litestar plugin test path. |
| `.agents/bundles/knowledge/domains/extensions/oracle-apex.md` | `t37` | APEX test path. |
| `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` | `t35`, `t36` | Extension test paths. |
| `.agents/bundles/knowledge/domains/data/postgres-limitations.md` | `t31`, `t35` | Postgres test names. |
| `.agents/bundles/product/product-guidelines.md` | `t36` | Drop-in names test path. |
| `.agents/bundles/research/upstream-sqlspec-direct-arrow-write.md` | `t36` | Storage test path. |
| `.agents/bundles/specs/native-drivers-expansion/**` | `t49` | Verify per-engine test paths [^native-drivers]. |
| `CHANGELOG.md` | `t30` | One internal line for approved PA-26 scanner removal. Test moves get no entry. |

`.agents/bundles/log.md` keeps its historical paths.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R7 delete low-signal tests | `t01` to `t03`, `t08` to `t12`, `t30` |
| R7 parametrize twins | `t16` to `t19`, `t25`, `t26` |
| R7 mirror source layout | `t28`, `t29`, `t31` to `t37` |
| R3 one implementation | `t13` to `t16`, `t18`, `t25`, `t26` |
| R4 dead code removal | `t10`, `t13`, `t14`, `t15` |
| R6 file size | `t31` to `t37` |
| R9 docs in step | `t31` to `t37`, `t49`, `t50` |

## 5. Implementation Plan

- [x] [215d1369] ch10-tests-data:t01 — Delete db tombstone and structure-pin tests (tasks/t01-db-pins.md)
- [x] [58e36e11] ch10-tests-data:t02 — Delete SQLSpec tombstone and structure-pin tests (tasks/t02-sqlspec-pins.md)
- [x] [25e950d2] ch10-tests-data:t03 — Delete data-plane and host-framework extension tombstones and pins (tasks/t03-extension-pins.md)
- [x] [4fdf7dd0] ch10-tests-data:t08 — Replace SQLSpec cache-hit executor identity pins (tasks/t08-sqlspec-private-pins.md)
- [x] [50cda042] ch10-tests-data:t09 — Replace broker lease private-detail pins (tasks/t09-lease-private-pins.md)
- [x] [50cda042] ch10-tests-data:t10 — Remove tests of deleted defensive branches (tasks/t10-defensive-branch-residue.md)
- [x] [c9a2ea9f] ch10-tests-data:t11 — Replace wall-clock waits in db tests (tasks/t11-db-wallclock-waits.md)
- [x] [f75c54fe] ch10-tests-data:t12 — Fix fixed SHM name and extension waits (tasks/t12-ext-shm-name-and-waits.md)
- [x] [42dc1fc9] ch10-tests-data:t13 — Hoist shared db doubles into one module (tasks/t13-shared-db-doubles.md)
- [x] [72151e7a] ch10-tests-data:t14 — Move engine doubles out of test modules (tasks/t14-engine-doubles-out-of-tests.md)
- [x] [f2164e4a] ch10-tests-data:t15 — Hoist shared SQLSpec doubles into one module (tasks/t15-sqlspec-doubles.md)
- [x] [fbc0d59b] ch10-tests-data:t16 — Share one pipeline exit contract across engines (tasks/t16-pipeline-exit-contract.md)
- [x] [249b86d1] ch10-tests-data:t17 — Parametrize relational and cloud db twin tests (tasks/t17-twins-db-relational-cloud.md)
- [x] [b906b97e] ch10-tests-data:t18 — Parametrize Postgres, Redis, and Valkey twin tests (tasks/t18-twins-db-postgres-redis-valkey.md)
- [x] [755b1b61] ch10-tests-data:t19 — Parametrize SQLSpec and extension twin tests (tasks/t19-twins-extensions.md)
- [x] [e72cb33f] ch10-tests-data:t25 — Share SQLSpec adapter registration and error contracts (tasks/t25-adapter-contract-registry.md)
- [x] [67ee7939] ch10-tests-data:t26 — Share SQLSpec ADK store and reconcile contracts (tasks/t26-adapter-contract-adk-reconcile.md)
- [x] [4cea6b39] ch10-tests-data:t27 — Rename ticket and version labels in tests (tasks/t27-stale-test-labels.md)
- [x] [ce5c66ff] ch10-tests-data:t28 — Collect db source scanners into one file (tasks/t28-collect-db-scanners.md)
- [x] [62d428c0] ch10-tests-data:t29 — Collect extension source scanners into one file (tasks/t29-collect-ext-scanners.md)
- [x] [7115d99d] ch10-tests-data:t30 — Delete style and tombstone source scanners (tasks/t30-pa26-delete-style-scanners.md)
- [x] [376da801] ch10-tests-data:t31 — Move and split Postgres doubles and test files (tasks/t31-move-postgres.md)
- [x] [96866faf] ch10-tests-data:t32 — Split Oracle, MySQL, and MSSQL tests into engine directories (tasks/t32-move-oracle-mysql-mssql.md)
- [x] [538a806a] ch10-tests-data:t33 — Split Spanner, BigQuery, SQLite, DuckDB, and Redis/Valkey tests (tasks/t33-move-spanner-bigquery-sqlite-duckdb-redis-valkey.md)
- [x] [c9781388] ch10-tests-data:t34 — Move db core, dialer, DB-API, and broker tests (tasks/t34-move-db-core-dialers-dbapi-broker.md)
- [x] [4b7a0882] ch10-tests-data:t35 — Split SQLSpec adapter and core test files (tasks/t35-move-sqlspec.md)
- [x] [94421fea] ch10-tests-data:t36 — Split SQLAlchemy, alchemy, storage, GCP, and drop-in tests (tasks/t36-move-sqlalchemy-alchemy-gcp-dropin.md)
- [x] [77fe92be] ch10-tests-data:t37 — Move host-framework tests and misplaced files (tasks/t37-move-host-frameworks-misplaced.md)
- [x] [77fe92be] ch10-tests-data:t49 — Verify native-drivers-expansion alignment to the engine layout (tasks/t49-native-drivers-test-paths.md)
- [x] [4e0a8876] ch10-tests-data:t50 — Document the db and extension test layout (tasks/t50-docs-test-layout.md)

### Execution Order

- `t01`, `t02`, and `t03` touch disjoint files and can run in any order.
- `t08` to `t19` and `t25` to `t27` chain through `depends_on` wherever they share a file.
- `t28` and `t29` collect scanners before any move. `t30` depends on `t28` and `t29` and runs independently of `t31` to `t37`.
- `t31` to `t37` and `t49` run in sequence because each move batch edits `polyglot-test-matrix.md`. `t50` depends on `t30` and `t49`.

### Before the First Task

```bash
make dev
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q | tail -1
```

Record the collected count in the first commit message. Move batches compare against the count left by the last logic task.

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

Chapter completed and reviewed at `bc69d87d` (`30` completed, `0` pending, `0` blocked, `0` deferred). All tombstones, structure pins, private executor/lease pins, wall-clock ordering waits, and PA-26 style scanners are removed; sync/async twins are parametrized through `settle`; shared doubles and pipeline exit contracts live in `_doubles.py` and `_pipeline_contract.py`; `db/` and `extensions/` tests mirror the source packages with `__init__.py` in every directory (`9,187` collected tests preserved across all move batches: `9,148` under `db/` + `extensions/` and `39` in the four relocated files); and all `code-reviewer` and `quality-reviewer` findings (`Q-01`–`Q-07`, `REV-01`–`REV-06`) are remediated with Fast Chapter Gate, strict `mypy` (`177` files), and `review_setup validate` green.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix with cited test source paths.
[^makefile]: `Makefile` — Engine test targets that name test files.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Fast Chapter Gate rules.
[^native-drivers]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Planned driver wheels that add db unit tests.
