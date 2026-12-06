---
type: Task
id: "ch04-sybase:t41"
chapter_id: ch04-sybase
title: "Wire verify_wheels.py, Makefile, CI, and release workflows"
description: "Register sybase in verify_wheels.py, build_ci_wheels.py, variable-driven Makefile targets, and GitHub Actions ci.yml and release.yaml workflows."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t33"
  - "ch04-sybase:t35"
  - "ch04-sybase:t36"
  - "ch04-sybase:t40"
read_set:
  - "tools/scripts/verify_wheels.py::STANDALONE_SPECS"
  - "tools/scripts/verify_wheels.py::COMPANION_SPECS"
  - "tools/scripts/build_ci_wheels.py::COMPANION_PACKAGES"
  - "Makefile::EXTENSIONS"
  - "Makefile::WHEEL_PACKAGES"
  - "Makefile::db-conformance"
  - "Makefile::mssql-test"
  - ".github/workflows/ci.yml"
  - ".github/workflows/release.yaml"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py"
  - "src/py/tests/unit/tools/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two"
files:
  - tools/scripts/verify_wheels.py
  - tools/scripts/build_ci_wheels.py
  - Makefile
  - .github/workflows/ci.yml
  - .github/workflows/release.yaml
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - "src/py/tests/unit/tools/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two"
estimated_loc: 100
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "Companion package tuple and CI wheel verification CLI"
  - id: wheel-verifier-cleanup
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t12-tools-wheel-verifier-consolidation.md
    title: "Consolidated table-driven verify_wheels.py and WHEEL_PACKAGES pattern recipe"
  - id: makefile-cleanup
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t16-makefile-compose-lint-and-build.md
    title: "Variable-driven EXTENSIONS and STUBTEST_MODULES Makefile layout"
  - id: ci-cleanup
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t18-ci-call-makefile-targets.md
    title: "Post-cleanup CI Makefile delegation recipes"
  - id: makefile
    resource: Makefile
    title: "dev, dev-ext, stubtest, db-conformance, mssql-test, and wheel-check targets"
  - id: ci-workflow
    resource: .github/workflows/ci.yml
    title: "Path filters, db_matrix, and stubtest checks"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Per-package wheel build, smoke check, and PyPI publish matrix"
  - id: optional-wheels-test
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Wheel verifier and companion package unit tests"
tags:
  - sybase
  - wiring
  - makefile
  - ci
  - release
---

# Wire verify_wheels.py, Makefile, CI, and release workflows

## Objective & Scope Boundary

Add `sybase` to the consolidated wheel verifier, the variable-driven `Makefile` lists and engine targets, and the GitHub Actions CI and release workflows in one task matching `ch03-db2:t31`. Re-anchor on the `mssql` entries and keep the live Sybase container job in the full CI lane only. [^wheel-builder] [^wheel-verifier-cleanup] [^makefile-cleanup] [^ci-cleanup] [^makefile] [^ci-workflow] [^release-workflow] [^optional-wheels-test]

## Bounded Read Manifest

- `tools/scripts/verify_wheels.py::STANDALONE_SPECS` and `::COMPANION_SPECS`
- `tools/scripts/build_ci_wheels.py::COMPANION_PACKAGES`
- `Makefile::EXTENSIONS`, `::WHEEL_PACKAGES`, `::db-conformance`, `::mssql-test`
- `.github/workflows/ci.yml` (`db_code` path filter, `stubtest`, `db_matrix`)
- `.github/workflows/release.yaml` (wheel matrix, sdist loop, combined install, smoke dict, `upload_pypi`)
- `src/py/tests/unit/db/test_optional_driver_wheels.py`
- `src/py/tests/unit/tools/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two`

## Contracts & Edge Cases

- `tools/scripts/verify_wheels.py`: register `sybase` in `STANDALONE_SPECS` (`wheel_glob="vertebra_sybase-*.whl"`, `extension_prefix="vertebra/_sybase"`, `forbid_python_files=True`, mirroring `mssql`, and in `COMPANION_SPECS` if paired companion archive verification applies); add `"sybase"` to `tools/scripts/build_ci_wheels.py::COMPANION_PACKAGES`. Verify table coverage via `src/py/tests/unit/db/test_optional_driver_wheels.py`.
- `Makefile`:
  - Add `sybase` to `EXTENSIONS` (automatically propagating to `STUBTEST_MODULES`, `dev`, `build`, `dev-ext`, `stubtest`, `lint`, and `lint-all`) and to `WHEEL_PACKAGES` (automatically wiring `sybase-wheel-check` through the `%-wheel-check:` pattern rule calling `tools/scripts/verify_wheels.py --package sybase`).
  - Append `sybase` at the end of `db-conformance` allowed engines and usage text so the prefix asserted by `test_db_conformance_missing_engine_exits_two` stays intact.
  - Add `sybase-test` mirroring `mssql-test`: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --locked`, `uv run --no-sync python -m mypy.stubtest vertebra._sybase`, and `uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/ src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/integration/db/test_sybase_native.py src/py/tests/integration/db/test_driver_conformance.py -k sybase`.
- `.github/workflows/ci.yml` (post-`ch12:t18` recipes): add `'src/rs/vertebra-sybase/**'` to the `db_code` path filter; confirm `stubtest` covers `vertebra._sybase` (via `make stubtest` / `STUBTEST_MODULES` where delegated, or by adding `vertebra._sybase` if listed explicitly); append `{"engine":"sybase","package":"sybase","version":"","python-version":"3.12"}` at the end of the full `db_matrix` only (with `SYBASE_STARTUP_TIMEOUT: "300"`), leaving the lean PR matrix unchanged.
- `.github/workflows/release.yaml`: add the wheel matrix entry (`name: sybase`, `path: src/rs/vertebra-sybase`, `module: vertebra._sybase`, `exports: SyncSybaseClient AsyncSybaseClient`), the sdist loop entry, the combined install line, the import smoke dictionary entry, and the `upload_pypi` matrix entry. Follow the root spec's PyPI First-Release Bootstrap section before the first release tag.
- Do not re-add deleted Makefile or CI config-pin assertions to `test_bench_infrastructure.py` (removed under PA-26); run `src/py/tests/unit/tools/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two` only if present.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Debug build | `make dev-ext EXT=sybase` | `vertebra._sybase` imports with `GIL_USED is False` |
| Wheel verifier | `test_optional_driver_wheels.py` | Passes with `sybase` registered in `verify_wheels.py` and `COMPANION_PACKAGES` |
| Makefile targets | `make -n sybase-test sybase-wheel-check stubtest` | Expand cleanly; `sybase-wheel-check` invokes `verify_wheels.py --package sybase` |
| Conformance usage | `test_db_conformance_missing_engine_exits_two` | Usage prefix unchanged |
| Workflows YAML | `.github/workflows/ci.yml`, `.github/workflows/release.yaml` | Parse with `yaml.safe_load`; `sybase` in full `db_matrix` only and all release steps |

## Verification

```bash
make dev-ext EXT=sybase
uv run --no-sync python -c "import vertebra._sybase as s; assert s.GIL_USED is False"
make -n sybase-test sybase-wheel-check stubtest >/dev/null
uv run --no-sync python -c "import pathlib, yaml; ci = pathlib.Path('.github/workflows/ci.yml').read_text(); rel = pathlib.Path('.github/workflows/release.yaml').read_text(); yaml.safe_load(ci); yaml.safe_load(rel); assert 'src/rs/vertebra-sybase/**' in ci; assert rel.count('sybase') >= 5"
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py -q --tb=short
uv run --no-sync pytest src/py/tests/unit/tools/test_bench_infrastructure.py -k "db_conformance_missing_engine" -q --tb=short
```

## Acceptance Criteria

- [ ] `verify_wheels.py` and `build_ci_wheels.py` register `sybase` and `test_optional_driver_wheels.py` passes.
- [ ] `Makefile` lists `sybase` in `EXTENSIONS`, `WHEEL_PACKAGES`, `db-conformance`, and defines `sybase-test` pointing at `src/py/tests/unit/db/adapters/sybase/`. `make sybase-wheel-check` itself runs at `/flow:finish`.
- [ ] Both workflows parse; `ci.yml` filters `src/rs/vertebra-sybase/**`, covers `vertebra._sybase` in `stubtest`, and keeps the container row in the full lane; `release.yaml` builds, smoke-tests, packages, and publishes `vertebra-sybase`.

[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — Companion package tuple and CI wheel verification CLI.
[^wheel-verifier-cleanup]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t12-tools-wheel-verifier-consolidation.md` — Consolidated table-driven `verify_wheels.py` and `WHEEL_PACKAGES` pattern recipe.
[^makefile-cleanup]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t16-makefile-compose-lint-and-build.md` — Variable-driven `EXTENSIONS` and `STUBTEST_MODULES` Makefile layout.
[^ci-cleanup]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t18-ci-call-makefile-targets.md` — Post-cleanup CI Makefile delegation recipes.
[^makefile]: `Makefile` — `dev`, `dev-ext`, `stubtest`, `db-conformance`, `mssql-test`, and wheel-check targets.
[^ci-workflow]: `.github/workflows/ci.yml` — Path filters, `db_matrix`, and stubtest checks.
[^release-workflow]: `.github/workflows/release.yaml` — Per-package wheel build, smoke check, and PyPI publish matrix.
[^optional-wheels-test]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Wheel verifier and companion package unit tests.
