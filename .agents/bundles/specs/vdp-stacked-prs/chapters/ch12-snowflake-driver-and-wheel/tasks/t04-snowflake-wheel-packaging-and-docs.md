---
type: Task
id: "ch12:t04"
chapter_id: ch12-snowflake-driver-and-wheel
title: "Wire Snowflake companion wheel packaging, CI matrix, tests, and docs"
description: "Register vertebra-snowflake across pyproject.toml, vertebra-http/pyproject.toml, Makefile, verify_wheels.py, release.yaml, runtime thread-name tests, areas.toml, wheel/GIL tests, and OKF docs."
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on:
  - "ch07:t04"
  - "ch12:t03"
read_set:
  - .agents/bundles/specs/vdp-stacked-prs/chapters/ch12-snowflake-driver-and-wheel/spec.md
  - pyproject.toml
  - crates/vertebra-http/pyproject.toml
  - crates/vertebra-databricks/pyproject.toml
  - Makefile
  - tools/scripts/verify_wheels.py
  - tools/scripts/check_extras.py
  - .github/workflows/release.yaml
  - crates/vertebra-core/src/runtime.rs
  - .agents/skills/review-core/references/areas.toml
  - .agents/skills/review-pyo3-bridge/SKILL.md
  - AGENTS.md
  - tests/unit/test_freethreaded_gil.py
  - tests/unit/db/test_optional_driver_wheels.py
  - tests/unit/build/packaging/test_extension_wheels.py
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/product/tech-stack.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
files:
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
  - crates/vertebra-spanner/pyproject.toml
  - crates/vertebra-sqlite/pyproject.toml
  - crates/vertebra-sybase/pyproject.toml
  - crates/vertebra-valkey/pyproject.toml
  - Makefile
  - tools/scripts/verify_wheels.py
  - .github/workflows/release.yaml
  - crates/vertebra-core/src/runtime.rs
  - .agents/skills/review-core/references/areas.toml
  - .agents/skills/review-pyo3-bridge/SKILL.md
  - AGENTS.md
  - tests/unit/test_freethreaded_gil.py
  - tests/unit/db/test_optional_driver_wheels.py
  - tests/unit/build/packaging/test_extension_wheels.py
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/product/tech-stack.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
tests:
  - crates/vertebra-core/src/runtime.rs
  - tests/unit/test_freethreaded_gil.py
  - tests/unit/db/test_optional_driver_wheels.py
  - tests/unit/build/packaging/test_extension_wheels.py
estimated_loc: 320
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T05:00:00Z"
commit: "6f2a8d320"
last_verified_commit: "6f2a8d320"
last_verified_at: "2027-01-02T05:14:00Z"
verification_evidence: "check_extras, check_package_metadata, wheel+sdist verify_wheels PASS, runtime thread-name test, 860/860 pytest, flow okf validate 191/0/0, review-check, XHigh APPROVE"
sources:
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Root vertebra-core optional extras, uv sources, and SQLAlchemy entry points"
  - id: server-pyproject
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "vertebra-server mirrored optional extras"
  - id: makefile
    resource: repo:Makefile
    title: "DB_EXTENSIONS, TEST_ENGINES, and ENGINE_PY_SHARED targets"
  - id: verify-wheels
    resource: repo:tools/scripts/verify_wheels.py::COMPANION_SPECS
    title: "Companion wheel isolation verifier registry"
  - id: check-extras
    resource: repo:tools/scripts/check_extras.py
    title: "Automatic vertebra.db.adapters.<slug>._native extras parity verifier"
  - id: release-yaml
    resource: repo:.github/workflows/release.yaml
    title: "cibuildwheel matrix, delvewheel namespace pkgs, smoke test, and publish jobs"
  - id: runtime-tests
    resource: repo:crates/vertebra-core/src/py_async/tests.rs::format_runtime_thread_name_and_worker_resolution
    title: "Runtime thread-name <= 15-byte invariant test (relocated to crates/vertebra-core/src/runtime.rs in ch01:t02)"
  - id: review-areas
    resource: repo:.agents/skills/review-core/references/areas.toml
    title: "Review area path ownership manifest"
  - id: okf-drivers
    resource: repo:.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "Database drivers OKF guide"
  - id: okf-tech-stack
    resource: repo:.agents/bundles/product/tech-stack.md
    title: "Technology stack OKF guide"
  - id: okf-packaging
    resource: repo:.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
    title: "Packaging and wheel matrix OKF concept"
tags:
  - snowflake
  - packaging
  - wheels
  - ci
  - docs
---

# `ch12:t04` — Wire Snowflake Companion Wheel Packaging, CI Matrix, Tests, and Docs

## Objective & Scope Boundary

Complete the companion-wheel packaging checklist for `vertebra-snowflake` across all repository manifests, CI release jobs, wheel/GIL/runtime tests, review area routing, and OKF documentation [^root-pyproject] [^server-pyproject] [^verify-wheels] [^release-yaml].

**Rebase Stack Order**: When stacking PRs, rebase this task's packaging manifest edits onto `ch07` (`wire`) before merge so `ch07` -> `ch12` -> `ch13` update `pyproject.toml`, `crates/vertebra-http/pyproject.toml`, `Makefile`, `verify_wheels.py`, `release.yaml`, and wheel count assertions in deterministic order.

## Bounded Read Manifest

- `pyproject.toml`, `crates/vertebra-http/pyproject.toml`, and sibling companion `crates/vertebra-<db>/pyproject.toml` — optional extras, `[tool.uv.sources]`, SQLAlchemy entry points, and adapter exclude globs [^root-pyproject] [^server-pyproject].
- `Makefile`, `tools/scripts/verify_wheels.py`, and `tools/scripts/check_extras.py` — extension lists, `TEST_ENGINES`, and `COMPANION_SPECS` [^makefile] [^verify-wheels] [^check-extras].
- `.github/workflows/release.yaml` — `build_wheels` (`wire-platform` group from `ch07:t04`), `CIBW_REPAIR_WHEEL_COMMAND_WINDOWS`, `build_sdist`, `test_wheels`, `verify_dists`, and `upload_pypi` [^release-yaml].
- `crates/vertebra-core/src/runtime.rs` (canonical owner of `format_runtime_thread_name_and_worker_resolution` after `ch01:t02`), `.agents/skills/review-core/references/areas.toml`, `AGENTS.md`, and `.agents/skills/review-pyo3-bridge/SKILL.md` [^runtime-tests] [^review-areas].
- `tests/unit/{test_freethreaded_gil.py,db/test_optional_driver_wheels.py,build/packaging/test_extension_wheels.py}` — wheel, SQLAlchemy entry-point, and GIL assertions.
- `.agents/bundles/{knowledge/domains/data/database-drivers-and-dialers.md,product/tech-stack.md,knowledge/domains/frontend/packaging-and-pgo.md}` — OKF chapters [^okf-drivers] [^okf-tech-stack] [^okf-packaging].

## Contracts & Edge Cases

- **Manifests (`pyproject.toml`, `crates/vertebra-http/pyproject.toml`, sibling `crates/vertebra-<db>/pyproject.toml`)**:
  - Root `pyproject.toml`: add `snowflake = ["vertebra-snowflake==<version>"]` under `[project.optional-dependencies]`, `vertebra-snowflake = { path = "crates/vertebra-snowflake", editable = true }` under `[tool.uv.sources]`, and `"snowflake.vertebra"` / `"snowflake.vertebra_async"` under `[project.entry-points."sqlalchemy.dialects"]` [^root-pyproject].
  - `crates/vertebra-http/pyproject.toml`: mirror `snowflake = ["vertebra-snowflake==<version>"]` under `[project.optional-dependencies]` (`python/vertebra/db/**` is already excluded from `vertebra-server`) [^server-pyproject].
  - All 14 sibling companion `crates/vertebra-<db>/pyproject.toml` files (`bigquery`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `sybase`, `valkey`): add `snowflake` to `[tool.maturin].exclude` glob `**/python/vertebra/db/adapters/{...,snowflake,...}/**` so `vertebra/db/adapters/snowflake/_native.pyi` never leaks into sibling companion sdists or wheels.
  - `tools/scripts/check_extras.py` already resolves `vertebra.db.adapters.snowflake._native` automatically via its `vertebra.db.adapters.<slug>._native` prefix rule [^check-extras].
- **Makefile & Wheel Verifier (`Makefile`, `tools/scripts/verify_wheels.py`)**:
  - `Makefile`: add `snowflake` to `DB_EXTENSIONS` and `TEST_ENGINES`, and add `ENGINE_PY_SHARED_snowflake := $(SQL_CORE_SHARED_TESTS)` (matching `databricks`), automatically enabling `make snowflake-test` and `make snowflake-wheel-check` [^makefile].
  - `tools/scripts/verify_wheels.py`: add `"snowflake"` to `CompanionPackage`, `WheelPackage`, and `COMPANION_SPECS` with `core_sentinel="vertebra/db/adapters/snowflake/driver.py"`, exports `("SyncSnowflakeClient", "AsyncSnowflakeClient", "SyncSnowflakeCursor", "AsyncSnowflakeCursor", "FREE_THREADED", "GIL_USED")`, pre-install `MissingDependencyError` probe asserting `vertebra-core[snowflake]`, and post-install probe [^verify-wheels].
- **Release Workflow (`.github/workflows/release.yaml`)**:
  - Place `snowflake` (`crates/vertebra-snowflake`, `vertebra.db.adapters.snowflake._native`) as `p2` in the new non-excluded `wire-platform` matrix group (created by `ch07:t04` with `p1: wire`, NOT inside `sql-enterprise` which is excluded on `musllinux` and `windows-11-arm`) so the pure-Rust Snowflake wheel ships on all 7 platforms [^release-yaml].
  - Append `;vertebra.db.adapters.snowflake` to `CIBW_REPAIR_WHEEL_COMMAND_WINDOWS` `delvewheel --namespace-pkg`, add `snowflake` to `build_sdist`, `test_wheels` (exports + increment BOTH `expected_count` branches: `15 -> 16` on `windows-11-arm`, `19 -> 20` elsewhere), `verify_dists` (`expected_pkgs`), and `upload_pypi`.
- **Runtime Thread Name, Review Routing & Agent Docs**:
  - Update `crates/vertebra-core/src/runtime.rs` (canonical owner of `format_runtime_thread_name_and_worker_resolution` after `ch01:t02`) to add `"snowflake"` (`vtb-snowflake`, 13 bytes <= 15) [^runtime-tests].
  - Add `"crates/vertebra-snowflake/**"` and `"python/vertebra/db/adapters/snowflake/_native.pyi"` to `[areas.pyo3-bridge].paths` in `.agents/skills/review-core/references/areas.toml` [^review-areas].
  - Update `AGENTS.md` and `.agents/skills/review-pyo3-bridge/SKILL.md` to include `vertebra-snowflake` (`vertebra.db.adapters.snowflake._native`) in the PyO3 extension crate count, stub inventory, and focused test commands.
- **Wheel, Entry-Point & GIL Tests**:
  - Register `vertebra.db.adapters.snowflake._native` and its 4 native classes in `tests/unit/test_freethreaded_gil.py`.
  - Update `tests/unit/db/test_optional_driver_wheels.py`: register `vertebra-snowflake` in `SIBLING_WHEEL_MANIFESTS`, `_OPTIONAL_NATIVE_MISSING_PROBES`, `test_companion_wheel_and_sdist_isolation_verifier` (`L525`), `test_companion_wheel_verifier_rejects_forbidden_native_libs` (`L607`, if forbidden C-lib checks apply), and `test_companion_isolation_runtime_and_makefile_targets` (`L664` / `L666-687`).
  - Update `tests/unit/build/packaging/test_extension_wheels.py`: add `"snowflake"` to SQLAlchemy dialect entry-point tests at lines `16-68` (`test_pyproject_sqlalchemy_dialect_entry_points_set_is_complete` and `test_pyproject_sqlalchemy_dialect_entry_points_resolve`) as well as the optional-extension isolation matrix.
- **OKF Documentation**:
  - Update `database-drivers-and-dialers.md`, `tech-stack.md`, and `packaging-and-pgo.md` in present tense with zero standalone `---` body rules and valid `repo:` citations [^okf-drivers] [^okf-tech-stack] [^okf-packaging].

## Test Matrix

| Check / Test | Scope | Key Assertions |
| --- | --- | --- |
| `crates/vertebra-core/src/runtime.rs` test | `format_runtime_thread_name_and_worker_resolution` | `"snowflake"` formats to `"vtb-snowflake"` (`<= 15` bytes). |
| `tests/unit/test_freethreaded_gil.py` | `vertebra.db.adapters.snowflake._native` | `GIL_USED is False` and all 4 native classes exist. |
| `tests/unit/db/test_optional_driver_wheels.py` | Snowflake optional wheel, `L525`/`L607`/`L664` companion checks & `MissingDependencyError` | Pre-install probe surfaces `vertebra-core[snowflake]`; companion spec and sibling excludes pass isolation verifier. |
| `tests/unit/build/packaging/test_extension_wheels.py` | SQLAlchemy entry points (`L16-68`) & extension wheel isolation | `snowflake.vertebra`/`snowflake.vertebra_async` resolve; `snowflake` manifest, stub entry, and `Makefile` target wiring match. |
| `tools/scripts/{check_extras.py,check_package_metadata.py}` | Bidirectional extras & PEP 639 metadata | Zero mismatches across `pyproject.toml`, `vertebra-http/pyproject.toml`, and `crates/vertebra-snowflake/pyproject.toml`. |
| `flow okf validate --strict --json` + `make review-check` | OKF docs & review manifests | Zero schema, link, privacy, or area-routing errors. |

## Verification

```bash
cargo test -p vertebra-core format_runtime_thread_name_and_worker_resolution && uv run --no-sync pytest tests/unit/test_freethreaded_gil.py tests/unit/db/test_optional_driver_wheels.py tests/unit/build/packaging/test_extension_wheels.py -q --tb=short && uv run --no-sync python tools/scripts/check_extras.py && uv run --no-sync python tools/scripts/check_package_metadata.py && uv run --no-sync ruff check tools/scripts/verify_wheels.py tests/unit/test_freethreaded_gil.py tests/unit/db/test_optional_driver_wheels.py tests/unit/build/packaging/test_extension_wheels.py && flow okf validate --strict --json && make review-check
```

At PR closeout, run `make snowflake-wheel-check` to build and verify isolated core + `vertebra-snowflake` wheels and sdists end-to-end.

## Acceptance Criteria

- All companion-wheel manifests (`pyproject.toml`, `crates/vertebra-http/pyproject.toml`, all 14 sibling `crates/vertebra-<db>/pyproject.toml` excludes, `Makefile`, `verify_wheels.py`, `.github/workflows/release.yaml` `wire-platform` `p2` and `expected_count` `15->16` / `19->20`), `crates/vertebra-core/src/runtime.rs`, `areas.toml`, `AGENTS.md`, `.agents/skills/review-pyo3-bridge/SKILL.md`, and wheel/entry-point/GIL tests include `snowflake` cleanly.
- `check_extras.py`, `check_package_metadata.py`, `flow okf validate --strict --json`, and `make review-check` pass with zero errors.
- OKF `database-drivers-and-dialers.md`, `tech-stack.md`, and `packaging-and-pgo.md` accurately document `vertebra-snowflake` in present tense.

[^root-pyproject]: `pyproject.toml` — Root vertebra-core optional extras, uv sources, and SQLAlchemy entry points.
[^server-pyproject]: `crates/vertebra-http/pyproject.toml` — vertebra-server mirrored optional extras.
[^makefile]: `Makefile` — DB_EXTENSIONS, TEST_ENGINES, and ENGINE_PY_SHARED targets.
[^verify-wheels]: `tools/scripts/verify_wheels.py::COMPANION_SPECS` — Companion wheel isolation verifier registry.
[^check-extras]: `tools/scripts/check_extras.py` — Automatic vertebra.db.adapters.<slug>._native extras parity verifier.
[^release-yaml]: `.github/workflows/release.yaml` — cibuildwheel matrix, delvewheel namespace pkgs, smoke test, and publish jobs.
[^runtime-tests]: `crates/vertebra-core/src/py_async/tests.rs::format_runtime_thread_name_and_worker_resolution` — Runtime thread-name <= 15-byte invariant test (relocated to `crates/vertebra-core/src/runtime.rs` in `ch01:t02`).
[^review-areas]: `.agents/skills/review-core/references/areas.toml` — Review area path ownership manifest.
[^okf-drivers]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — Database drivers OKF guide.
[^okf-tech-stack]: `.agents/bundles/product/tech-stack.md` — Technology stack OKF guide.
[^okf-packaging]: `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` — Packaging and wheel matrix OKF concept.
