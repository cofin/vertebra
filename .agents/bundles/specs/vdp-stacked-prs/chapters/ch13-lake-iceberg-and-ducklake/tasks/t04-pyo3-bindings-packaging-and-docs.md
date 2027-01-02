---
type: Task
id: "ch13:t04"
chapter_id: ch13-lake-iceberg-and-ducklake
title: "Add PyO3 bindings, python/vertebra/db/lake/, wheel manifests, and lakehouse docs"
description: "Expose free-threaded vertebra.db.lake._native bindings and core-owned python/vertebra/db/lake/ APIs, wire all companion wheel packaging manifests after ch12, add GIL/wheel/unit tests, and author OKF and user lakehouse docs."
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
worksheet_format: full
depends_on:
  - "ch12:t04"
  - "ch13:t01"
  - "ch13:t02"
  - "ch13:t03"
read_set:
  - pyproject.toml
  - crates/vertebra-http/pyproject.toml
  - crates/vertebra-databricks/pyproject.toml
  - crates/vertebra-core/src/runtime.rs
  - python/vertebra/db/__init__.py
  - python/vertebra/db/arrow.py
  - Makefile
  - tools/scripts/verify_wheels.py
  - tools/scripts/_wheel_verify.py
  - tools/scripts/check_extras.py
  - tools/scripts/check_package_metadata.py
  - .github/workflows/release.yaml
  - .agents/skills/review-core/references/areas.toml
  - .agents/skills/review-pyo3-bridge/SKILL.md
  - AGENTS.md
  - tests/unit/test_freethreaded_gil.py
  - tests/unit/db/test_optional_driver_wheels.py
  - tests/unit/build/packaging/test_extension_wheels.py
  - .agents/bundles/index.md
  - .agents/bundles/knowledge/index.md
  - .agents/bundles/knowledge/domains/index.md
  - .agents/bundles/product/tech-stack.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - docs/usage/index.md
  - zensical.toml
files:
  - crates/vertebra-lake/Cargo.toml
  - crates/vertebra-lake/pyproject.toml
  - crates/vertebra-lake/README.md
  - crates/vertebra-lake/src/lib.rs
  - crates/vertebra-lake/src/py.rs
  - crates/vertebra-core/src/runtime.rs
  - python/vertebra/db/lake/__init__.py
  - python/vertebra/db/lake/config.py
  - python/vertebra/db/lake/catalog.py
  - python/vertebra/db/lake/_native.pyi
  - pyproject.toml
  - crates/vertebra-http/pyproject.toml
  - crates/vertebra-bigquery/pyproject.toml
  - crates/vertebra-databricks/pyproject.toml
  - crates/vertebra-db2/pyproject.toml
  - crates/vertebra-duckdb/pyproject.toml
  - crates/vertebra-mongodb/pyproject.toml
  - crates/vertebra-mssql/pyproject.toml
  - crates/vertebra-mysql/pyproject.toml
  - crates/vertebra-oracle/pyproject.toml
  - crates/vertebra-postgres/pyproject.toml
  - crates/vertebra-redis/pyproject.toml
  - crates/vertebra-snowflake/pyproject.toml
  - crates/vertebra-spanner/pyproject.toml
  - crates/vertebra-sqlite/pyproject.toml
  - crates/vertebra-sybase/pyproject.toml
  - crates/vertebra-valkey/pyproject.toml
  - Makefile
  - tools/scripts/verify_wheels.py
  - tools/scripts/check_extras.py
  - .github/workflows/release.yaml
  - .agents/skills/review-core/references/areas.toml
  - .agents/skills/review-pyo3-bridge/SKILL.md
  - AGENTS.md
  - .agents/bundles/index.md
  - .agents/bundles/knowledge/domains/index.md
  - .agents/bundles/knowledge/domains/data/lakehouse.md
  - .agents/bundles/knowledge/index.md
  - .agents/bundles/product/tech-stack.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - docs/usage/lakehouse.md
  - docs/usage/index.md
  - zensical.toml
tests:
  - crates/vertebra-core/src/runtime.rs
  - tests/unit/db/lake/test_lakehouse.py
  - tests/unit/test_freethreaded_gil.py
  - tests/unit/db/test_optional_driver_wheels.py
  - tests/unit/build/packaging/test_extension_wheels.py
estimated_loc: 1260
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T05:25:00Z"
commit: "e18e45802"
last_verified_commit: "e18e45802"
last_verified_at: "2027-01-02T16:52:00Z"
verification_evidence: "mypy.stubtest vertebra.db.lake._native PASS, wheel+sdist verify_wheels PASS, 345/345 pytest, check_extras, check_package_metadata, runtime thread-name test, flow okf validate 192/0/0, review-check, XHigh APPROVE"
sources:
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Root vertebra-core optional-dependencies, uv sources, and wheel excludes"
  - id: server-pyproject
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "vertebra-server mirrored extras and python/vertebra/db/** exclusion"
  - id: databricks-pyproject
    resource: repo:crates/vertebra-databricks/pyproject.toml
    title: "Companion wheel pyproject.toml and PEP 639 metadata template"
  - id: core-runtime-tests
    resource: repo:crates/vertebra-core/src/py_async/tests.rs::format_runtime_thread_name_and_worker_resolution
    title: "Runtime thread label 15-byte OS limit test (relocated to crates/vertebra-core/src/runtime.rs in ch01:t02)"
  - id: py-arrow
    resource: repo:python/vertebra/db/arrow.py::ArrowCursor
    title: "ArrowCursor and __arrow_c_stream__ Python surface"
  - id: makefile
    resource: repo:Makefile
    title: "EXTENSIONS, STUBTEST_MODULES, TEST_ENGINES, and wheel-check targets"
  - id: wheel-verify
    resource: repo:tools/scripts/verify_wheels.py::COMPANION_SPECS
    title: "Companion wheel verification specifications"
  - id: extras-check
    resource: repo:tools/scripts/check_extras.py::_resolve_companion_native_module
    title: "Companion native module extras mapping"
  - id: release-workflow
    resource: repo:.github/workflows/release.yaml
    title: "Release matrix, delvewheel namespace pkgs, sdist, wheel tests, and PyPI upload"
  - id: areas-toml
    resource: repo:.agents/skills/review-core/references/areas.toml
    title: "Review area routing for pyo3-bridge and runtime-ipc"
  - id: gil-tests
    resource: repo:tests/unit/test_freethreaded_gil.py
    title: "GIL_USED=False and immutable_type test registries"
  - id: wheel-tests
    resource: repo:tests/unit/db/test_optional_driver_wheels.py
    title: "Companion manifest isolation and MissingDependencyError probe tests"
  - id: ext-wheel-tests
    resource: repo:tests/unit/build/packaging/test_extension_wheels.py
    title: "Optional extension pyproject isolation test matrix"
  - id: zensical-toml
    resource: repo:zensical.toml
    title: "Documentation navigation configuration"
tags:
  - lakehouse
  - pyo3
  - python
  - packaging
  - wheels
  - docs
---

# `ch13:t04` — PyO3 Bindings, `python/vertebra/db/lake/`, Packaging & Docs

## Objective & Scope Boundary

Add free-threaded PyO3 bindings (`vertebra.db.lake._native`, `gil_used = false`, runtime thread label `vtb-lake`), build the core-owned Python package `python/vertebra/db/lake/` with zero new top-level `python/vertebra/` directories, wire all companion wheel packaging manifests and tests (rebased after `ch12-snowflake-driver-and-wheel`), and author OKF and user lakehouse documentation.

In scope:
- `crates/vertebra-lake/src/py.rs` (`#[cfg(feature = "pyo3")]`), `crates/vertebra-lake/pyproject.toml`, and `crates/vertebra-lake/README.md`.
- `python/vertebra/db/lake/{__init__.py,config.py,catalog.py,_native.pyi}` with `IcebergCatalogConfig`, `DuckLakeCatalogConfig`, sync/async catalog and table APIs, `ArrowCursor` / `__arrow_c_stream__` integration, and Python SQL driver bridge (routing local SQLite URIs through `SyncSQLiteDriver`/`AsyncSQLiteDriver` or stdlib `sqlite3` bridge so default `vertebra-lake` wheels stay SQL-driver-free).
- Packaging manifest updates across `pyproject.toml`, `crates/vertebra-http/pyproject.toml`, all 15 sibling companion `crates/vertebra-<db>/pyproject.toml` excludes, `Makefile`, `tools/scripts/verify_wheels.py`, `tools/scripts/check_extras.py`, `.github/workflows/release.yaml`, `crates/vertebra-core/src/runtime.rs`, `.agents/skills/review-core/references/areas.toml`, `AGENTS.md`, `.agents/skills/review-pyo3-bridge/SKILL.md`, and wheel/GIL test suites.
- OKF `lakehouse.md` (plus `.agents/bundles/index.md`, `knowledge/index.md`, `knowledge/domains/index.md`, `product/tech-stack.md`, `packaging-and-pgo.md`) and `docs/usage/lakehouse.md` (`docs/usage/index.md`, `zensical.toml`).

Out of scope:
- Core Rust Parquet, Iceberg, or DuckLake engine changes already completed in `ch13:t01`–`ch13:t03`.
- DataFusion `SessionContext` registration (`ch16`).

## Bounded Read Manifest

- `pyproject.toml`, `crates/vertebra-http/pyproject.toml`, `crates/vertebra-databricks/pyproject.toml` — Core/server/companion manifest patterns, exclude globs, and PEP 639 rules.
- `crates/vertebra-core/src/runtime.rs` — `RuntimeConfig` and canonical `format_runtime_thread_name_and_worker_resolution` test relocated in `ch01:t02` (for `vtb-lake` assertion).
- `python/vertebra/db/{__init__.py,arrow.py}` — `ArrowCursor`, `read_arrow_shm`, `__arrow_c_stream__`, and lazy exports.
- `Makefile`, `tools/scripts/{verify_wheels.py,_wheel_verify.py,check_extras.py,check_package_metadata.py}`, `.github/workflows/release.yaml`, `.agents/skills/review-core/references/areas.toml`, `AGENTS.md`, `.agents/skills/review-pyo3-bridge/SKILL.md`.
- `tests/unit/test_freethreaded_gil.py`, `tests/unit/db/test_optional_driver_wheels.py`, `tests/unit/build/packaging/test_extension_wheels.py`.
- `.agents/bundles/{index.md,knowledge/index.md,knowledge/domains/index.md,product/tech-stack.md,knowledge/domains/frontend/packaging-and-pgo.md}`, `docs/usage/index.md`, `zensical.toml`.

## Symbol & Signature Contracts

Reference shared layout in [`spec.md`](../spec.md):

- **Native Extension (`crates/vertebra-lake/src/py.rs`)**:
  - `#[pymodule(name = "_native", gil_used = false)]`: calls `configure_runtime(RuntimeConfig { label: "lake", default_workers: None, max_blocking_threads: None })`, exports `FREE_THREADED: bool`, `GIL_USED: bool = false`, `__version__: str`.
  - Frozen `immutable_type` PyClasses (`module = "vertebra.db.lake._native"`): `SyncLakeCatalog`, `AsyncLakeCatalog`, `SyncLakeTable`, `AsyncLakeTable`, `LakeSnapshot`, `LakeArrowStream`.
  - Sync methods release the GIL via `py.detach(|| block_on_runtime(...))`; async methods return `TaskAwaitable` via `spawn_rust_task_with_attr(..., "_vertebra_lake_drainer")`.
  - `LakeArrowStream` implements `__arrow_c_schema__()` and `__arrow_c_stream__(requested_schema=None)` exporting `FFI_ArrowArrayStream` via `PyCapsule` plus `to_shm_cursor()` producing a `VTBARROW` SHM frame readable by `ArrowCursor`[^py-arrow].
  - `append(data)` accepts Arrow C Stream capsules (`__arrow_c_stream__`) or Arrow IPC bytes via `vertebra_db::arrow_ffi::try_extract_arrow_ffi`.
  - DuckLake Python SQL bridge: keeps default `vertebra-lake` wheels SQL-driver-free (`default = ["pyo3", "iceberg", "ducklake"]`) by bridging Python SQL executors into `DuckLakeSqlBackend`. Local SQLite URIs (`sqlite://...` or local file paths) route through `SyncSQLiteDriver` / `AsyncSQLiteDriver` when `vertebra-sqlite` is installed, with a stdlib `sqlite3` bridge fallback when `vertebra-sqlite` is absent; active Vertebra sync/async SQL drivers (`SyncSQLiteDriver`, `AsyncPostgreSQLDriver`, `SyncDuckDBDriver`, `SyncMySQLDriver`, `SyncOracleDriver`, etc.) bridge directly into `DuckLakeSqlBackend`.
- **Python Package (`python/vertebra/db/lake/`)**:
  - `config.py`: `IcebergCatalogConfig`, `DuckLakeCatalogConfig`, `LakeScanOptions`, `LakeWriteOptions` (`FrozenBaseStruct`, Google docstrings, PEP 585/604/695 types, zero inline `#` comments).
  - `catalog.py`: `SyncLakeCatalog`, `AsyncLakeCatalog`, `SyncLakeTable`, `AsyncLakeTable`, `TableSnapshot`, `project_iceberg_to_ducklake`, `project_ducklake_to_iceberg`. Loads native module lazily with `ensure_module("vertebra.db.lake._native", package="vertebra-core[lake]", extra="lake")` so absent wheels fail loudly with `MissingDependencyError`.
  - `SyncLakeTable.scan(...)` and `AsyncLakeTable.scan(...)` return handles supporting `to_arrow_cursor() -> ArrowCursor`, `to_arrow_table()`, `to_polars()`, and `__arrow_c_stream__()`.
  - `_native.pyi`: Complete stub matching every exported symbol and method signature in `py.rs`.
- **Packaging Manifest Matrix (stacking directly after `ch12:t04` `snowflake`)**:
  - `crates/vertebra-lake/pyproject.toml`: `name = "vertebra-lake"`, `dependencies = ["vertebra-core==0.14.0"]`, `python-source = "../../python"`, `python-packages = []`, `module-name = "vertebra.db.lake._native"`, `include = [{ path = "vertebra/db/lake/_native.pyi", format = ["sdist", "wheel"] }]`, `exclude` including `"**/python/vertebra/db/adapters/**"` (plus standard core/server/build/storage/py excludes), PEP 639 license `"MIT"`, complete `[project.urls]` (`Homepage`, `Documentation`, `Source`, `Issues`, `Changelog`) matching `crates/vertebra-databricks/pyproject.toml`[^databricks-pyproject].
  - All 15 sibling companion `crates/vertebra-<db>/pyproject.toml` files (`bigquery`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `snowflake`, `spanner`, `sqlite`, `sybase`, `valkey`): add `"**/python/vertebra/db/lake/**"` to `[tool.maturin].exclude` so `vertebra/db/lake/_native.pyi` never leaks into sibling companion wheels or sdists.
  - `pyproject.toml`[^root-pyproject]: add `lake = ["vertebra-lake==0.14.0"]` to `[project.optional-dependencies]` and `vertebra-lake = { path = "crates/vertebra-lake", editable = true }` to `[tool.uv.sources]`.
  - `crates/vertebra-http/pyproject.toml`[^server-pyproject]: mirror `lake = ["vertebra-lake==0.14.0"]` in `[project.optional-dependencies]` (`**/python/vertebra/db/**` is already excluded).
  - `Makefile`[^makefile]: add `lake` to `EXTENSIONS`, add `vertebra.db.lake._native` to `STUBTEST_MODULES`, add `lake` to `TEST_ENGINES` with `ENGINE_RS_ARGS_lake := -p vertebra-lake --features catalog-sqlite --locked`, `ENGINE_STUB_lake := vertebra.db.lake._native`, `ENGINE_PY_PATHS_lake := tests/unit/db/lake`, `ENGINE_PY_SHARED_lake := tests/unit/db/test_optional_driver_wheels.py tests/unit/test_freethreaded_gil.py tests/unit/build/packaging/test_extension_wheels.py`.
  - `tools/scripts/verify_wheels.py`[^wheel-verify]: add `"lake"` to `CompanionPackage`, `WheelPackage`, and `COMPANION_SPECS` (`core_sentinel = "vertebra/db/lake/catalog.py"`, `forbidden_native_libs = ("libduckdb", "libpq", "libclntsh")`, preinstall `MissingDependencyError` probe, postinstall `GIL_USED is False` + memory catalog smoke probe).
  - `tools/scripts/check_extras.py`[^extras-check]: map `vertebra.db.lake._native` -> `("lake", "vertebra-lake")` in `_resolve_companion_native_module`.
  - `.github/workflows/release.yaml`[^release-workflow]: place `lake` (`crates/vertebra-lake`, `vertebra.db.lake._native`) as `p3` in the non-excluded `wire-platform` matrix group (alongside `p1: wire` from `ch07:t04` and `p2: snowflake` from `ch12:t04`), append `;vertebra.db.lake` to Windows `delvewheel --namespace-pkg`, add `lake` to `build_sdist`, `test_wheels` (increment BOTH `expected_count` branches: `16 -> 17` on `windows-11-arm`, `20 -> 21` elsewhere; add export checks; and add `name == "lake" -> "vertebra.db.lake._native"` in the `mod_path` conditional at `.github/workflows/release.yaml:815-817`), `verify_dists`, and `upload_pypi`.
  - `crates/vertebra-core/src/runtime.rs`[^core-runtime-tests]: append `"lake"` to `labels` in `format_runtime_thread_name_and_worker_resolution` (canonical owner after `ch01:t02`; `vtb-lake`, 8 bytes `<= 15`).
  - `.agents/skills/review-core/references/areas.toml`[^areas-toml]: add `crates/vertebra-lake/**` and `python/vertebra/db/lake/_native.pyi` under `pyo3-bridge` and `crates/vertebra-lake/**` under `runtime-ipc` `database-and-postgres` shard.
  - Documentation & agent/OKF indexes: author `.agents/bundles/knowledge/domains/data/lakehouse.md` and `docs/usage/lakehouse.md`, register them in `.agents/bundles/knowledge/domains/index.md`, `.agents/bundles/knowledge/index.md`, `.agents/bundles/index.md`, `docs/usage/index.md`, and `zensical.toml`[^zensical-toml], and update `.agents/bundles/product/tech-stack.md`, `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md`, `AGENTS.md`, and `.agents/skills/review-pyo3-bridge/SKILL.md`.

## Edge Cases & Error Semantics

- **Missing Companion Wheel**: Importing `vertebra.db.lake` succeeds without `vertebra-lake` installed; opening a catalog or calling native operations raises `MissingDependencyError` with `package == "vertebra-core[lake]"` and `install_package == "vertebra-core[lake]"`.
- **Exception Fidelity**: Map `LakeError::NotFound` -> `NotFoundError`, `LakeError::Conflict` -> `SerializationFailure`, `LakeError::InvalidSchema` / `LakeError::Parquet` / `LakeError::Avro` -> `DataError`, `LakeError::InvalidInput` -> `ValueError`, `LakeError::Unsupported` -> `NotSupportedError`, `LakeError::Cancelled` -> `QueryCancelledError`, `LakeError::Storage` / `LakeError::Catalog` -> `OperationalError`.
- **Free-Threaded Concurrency**: Constructing and scanning `SyncLakeCatalog` / `AsyncLakeCatalog` concurrently across 8 worker threads must not re-enable the GIL (`sys._is_gil_enabled() is False` on 3.14t/3.15t) or raise `BorrowMutError`.
- **Manifest Rebase Hygiene**: Stacking directly after `ch12:t04` (`depends_on: ["ch12:t04", ...]`), preserve `wire` (`p1`) and `snowflake` (`p2`) entries alongside `lake` (`p3`) in `pyproject.toml`, `Makefile`, `verify_wheels.py`, `check_extras.py`, and `release.yaml` (`expected_count` increments `16 -> 17` on `windows-11-arm` and `20 -> 21` elsewhere).

## Public-Seam Test Blueprint

- `tests/unit/db/lake/test_lakehouse.py`:
  - Config validation tests for `IcebergCatalogConfig` and `DuckLakeCatalogConfig`.
  - Sync and async Iceberg object-store catalog create -> append (PyArrow `Table` + `ArrowCursor`) -> scan (`to_arrow_cursor()`, `to_arrow_table()`, `__arrow_c_stream__()`) -> time travel (`snapshot_id` / `as_of_timestamp_ms`) -> conflict error tests.
  - Sync and async DuckLake catalog create -> inline append -> `flush_inlined_data()` -> scan -> time travel -> metadata-only Iceberg <-> DuckLake projection tests (covering both `SyncSQLiteDriver`/`AsyncSQLiteDriver` and stdlib `sqlite3` bridge for local SQLite URIs).
  - Missing-wheel `MissingDependencyError` test blocking `vertebra.db.lake._native` via `monkeypatch`.
- `tests/unit/test_freethreaded_gil.py`[^gil-tests]: add `vertebra.db.lake._native` to `_GIL_EXEMPT_MODULES` and all 6 native PyClasses to `_IMMUTABLE_PYCLASSES`.
- `tests/unit/db/test_optional_driver_wheels.py`[^wheel-tests]: add `vertebra-lake` to `SIBLING_WHEEL_MANIFESTS`, `_OPTIONAL_NATIVE_MISSING_PROBES`, `test_companion_wheel_and_sdist_isolation_verifier` (`L525`), `test_companion_wheel_verifier_rejects_forbidden_native_libs` (`L607`: `("lake", "libduckdb")`, `("lake", "libpq")`, `("lake", "libclntsh")`), and `test_companion_isolation_runtime_and_makefile_targets` (`L664` / `L666-687`).
- `tests/unit/build/packaging/test_extension_wheels.py`[^ext-wheel-tests]: add `("lake", "vertebra.db.lake._native", "vertebra/db/lake/_native.pyi")` to isolation matrix.

## Verification

```bash
cargo test -p vertebra-core format_runtime_thread_name_and_worker_resolution && uv run --no-sync ruff check python/vertebra/db/lake tests/unit/db/lake tools/scripts/verify_wheels.py tools/scripts/check_extras.py && uv run --no-sync mypy python/vertebra/db/lake tests/unit/db/lake tools/scripts/verify_wheels.py tools/scripts/check_extras.py && uv run --no-sync pyright python/vertebra/db/lake && uv run --no-sync pytest tests/unit/db/lake tests/unit/test_freethreaded_gil.py tests/unit/db/test_optional_driver_wheels.py tests/unit/build/packaging/test_extension_wheels.py -k "lake or isolation or gil" -q --tb=short && uv run --no-sync python tools/scripts/check_extras.py && uv run --no-sync python tools/scripts/check_package_metadata.py && make review-check
```

After building the native extension (`make dev-ext EXT=lake`), run `uv run --no-sync python -m mypy.stubtest vertebra.db.lake._native`, `make lake-wheel-check`, and `flow okf validate --strict --json`.

## Acceptance Criteria

1. `python/vertebra/db/lake/` exposes typed sync/async Iceberg and DuckLake APIs (routing local SQLite URIs through `SyncSQLiteDriver`/`AsyncSQLiteDriver` or stdlib `sqlite3` bridge while keeping default wheels SQL-driver-free) with zero new top-level `python/vertebra/` directories and clean `ArrowCursor` / `__arrow_c_stream__` integration.
2. `vertebra.db.lake._native` passes `mypy.stubtest`, declares `gil_used = false`, enforces `immutable_type` on all PyClasses, and passes `vtb-lake` runtime thread-name validation in `crates/vertebra-core/src/runtime.rs`.
3. `check_extras.py`, `check_package_metadata.py`, `make review-check`, sibling companion `**/python/vertebra/db/lake/**` excludes and `crates/vertebra-lake/pyproject.toml` `**/python/vertebra/db/adapters/**` exclude, `release.yaml` (`wire-platform` `p3`, `expected_count` `16->17` / `20->21`, `mod_path` at `L815-817`), wheel-isolation unit tests (`L525`/`L607`/`L664`), and `make lake-wheel-check` pass with zero leaks into `vertebra-core`, `vertebra-server`, or sibling companions.
4. `.agents/bundles/knowledge/domains/data/lakehouse.md`, `.agents/bundles/knowledge/domains/index.md`, `.agents/bundles/knowledge/index.md`, `.agents/bundles/index.md`, `AGENTS.md`, `.agents/skills/review-pyo3-bridge/SKILL.md`, `docs/usage/lakehouse.md`, `docs/usage/index.md`, and `zensical.toml`[^zensical-toml] are updated in present tense and pass `flow okf validate --strict --json`.

## Notes & Discoveries

- `crates/vertebra-http/pyproject.toml` already excludes `**/python/vertebra/db/**`, so placing the addon under `python/vertebra/db/lake/` keeps `vertebra-server` exclusion intact without extra exclude globs.

[^root-pyproject]: `pyproject.toml` — Root `vertebra-core` optional-dependencies, `uv` sources, and wheel excludes.
[^server-pyproject]: `crates/vertebra-http/pyproject.toml` — `vertebra-server` mirrored extras and `python/vertebra/db/**` exclusion.
[^databricks-pyproject]: `crates/vertebra-databricks/pyproject.toml` — Companion wheel `pyproject.toml` and PEP 639 metadata template.
[^core-runtime-tests]: `crates/vertebra-core/src/py_async/tests.rs::format_runtime_thread_name_and_worker_resolution` — Runtime thread label 15-byte OS limit test (relocated to `crates/vertebra-core/src/runtime.rs` in `ch01:t02`).
[^py-arrow]: `python/vertebra/db/arrow.py::ArrowCursor` — `ArrowCursor` and `__arrow_c_stream__` Python surface.
[^makefile]: `Makefile` — `EXTENSIONS`, `STUBTEST_MODULES`, `TEST_ENGINES`, and wheel-check targets.
[^wheel-verify]: `tools/scripts/verify_wheels.py::COMPANION_SPECS` — Companion wheel verification specifications.
[^extras-check]: `tools/scripts/check_extras.py::_resolve_companion_native_module` — Companion native module extras mapping.
[^release-workflow]: `.github/workflows/release.yaml` — Release matrix, `delvewheel` namespace pkgs, sdist, wheel tests, and PyPI upload.
[^areas-toml]: `.agents/skills/review-core/references/areas.toml` — Review area routing for `pyo3-bridge` and `runtime-ipc`.
[^gil-tests]: `tests/unit/test_freethreaded_gil.py` — `GIL_USED=False` and `immutable_type` test registries.
[^wheel-tests]: `tests/unit/db/test_optional_driver_wheels.py` — Companion manifest isolation and `MissingDependencyError` probe tests.
[^ext-wheel-tests]: `tests/unit/build/packaging/test_extension_wheels.py` — Optional extension `pyproject` isolation test matrix.
[^zensical-toml]: `zensical.toml` — Documentation navigation configuration.
