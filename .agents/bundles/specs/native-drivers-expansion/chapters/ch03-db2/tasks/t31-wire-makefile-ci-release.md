---
type: Task
id: "ch03-db2:t31"
chapter_id: ch03-db2
title: "Wire Makefile targets, CI, and release workflow"
description: "Add db2 to variable-driven Makefile EXTENSIONS and WHEEL_PACKAGES, add db2-test, wire post-cleanup CI filters and amd64 conformance job, and update release.yaml."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t29"
read_set:
  - "Makefile"
  - ".github/workflows/ci.yml"
  - ".github/workflows/release.yaml"
  - "src/py/tests/unit/tools/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two"
files:
  - Makefile
  - .github/workflows/ci.yml
  - .github/workflows/release.yaml
tests:
  - "src/py/tests/unit/tools/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two"
estimated_loc: 120
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: makefile
    resource: Makefile
    title: "Build, stubtest, engine-test, and wheel-check recipes"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Per-package PyPI OIDC trusted publisher matrix"
  - id: cleanup-makefile
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t16-makefile-compose-lint-and-build.md
    title: "Variable-driven Makefile EXTENSIONS, STUBTEST_MODULES, and WHEEL_PACKAGES composition"
  - id: cleanup-ci
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t18-ci-call-makefile-targets.md
    title: "Post-cleanup CI delegation to Makefile targets"
tags:
  - db2
  - ci
  - release
---

# Wire `Makefile` targets, CI, and release workflow

## Objective & Scope Boundary

Add `vertebra-db2` to the post-cleanup variable-driven `Makefile`, `.github/workflows/ci.yml`, and `.github/workflows/release.yaml` [^makefile] [^release-workflow] [^cleanup-makefile] [^cleanup-ci]. Keep the Databricks and MongoDB entries from earlier chapters. Locate the variable lists and `oracle` entries by symbol rather than line numbers.

## Bounded Read Manifest

- `Makefile` (`EXTENSIONS`, `WHEEL_PACKAGES`, `dev-ext`, `db-conformance`, and engine `*-test` targets)
- `.github/workflows/ci.yml` (`db_code` filter, stubtest step, `conformance-oracle` job, summary `needs:`)
- `.github/workflows/release.yaml` (matrix rows, sdist loop, smoke install/import map, extras check, OIDC upload matrix)
- `src/py/tests/unit/tools/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two` (config-pin assertions on Makefile/CI text were removed under PA-26)

## Contracts & Edge Cases

- `Makefile` [^cleanup-makefile]:
  - Add `db2` to `EXTENSIONS` (automatically covers `dev`, `build`, `--exclude vertebra-db2`, and `STUBTEST_MODULES` / `make stubtest`).
  - Add `db2` to `WHEEL_PACKAGES` (automatically registers `db2-wheel-check` through the `%-wheel-check:` pattern recipe invoking `tools/scripts/verify_wheels.py --package db2`).
  - Add `db2` to the `dev-ext` help list and append `db2` at the end of the `db-conformance` `ENGINE is required:` usage list (preserving the leading prefix asserted by `test_db_conformance_missing_engine_exits_two`).
  - Add `db2-test` target running `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --locked --quiet`, `uv run --no-sync python -m mypy.stubtest vertebra._db2`, and `uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/ -q` (using `--no-sync`, with no redundant `PYTHONPATH`).
- `.github/workflows/ci.yml` [^cleanup-ci]:
  - Add `'src/rs/vertebra-db2/**'` to `db_code`.
  - Confirm `make stubtest` / `make lint-py` picks up `vertebra._db2` via `EXTENSIONS` without adding inline stubtest copies (update any explicit stubtest matrix step only if one remains outside `Makefile`).
  - Add a `conformance-db2` job modeled on `conformance-oracle` (`ubuntu-latest`, `amd64`, full-CI label, `main` push, nightly) running `make db-conformance ENGINE=db2 VERSION=12.1`, joined to the summary `needs:` with the same `if:` pattern.
- `.github/workflows/release.yaml`: matrix row `{ name: db2, path: src/rs/vertebra-db2, module: vertebra._db2, exports: "SyncDb2Client AsyncDb2Client SyncDb2Pool AsyncDb2Pool" }`, sdist loop, smoke install and import map, the `vertebra-core[...]` extras check, and the OIDC upload matrix. Follow the root spec PyPI First-Release Bootstrap section before the first tag.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| YAML | Both workflows | `yaml.safe_load` succeeds. |
| Dry runs | `make -n db2-test db2-wheel-check stubtest` | Recipes print; `db2-wheel-check` invokes `verify_wheels.py --package db2`; `stubtest` includes `vertebra._db2`. |
| Conformance CLI guard | `test_bench_infrastructure.py -k db_conformance_missing_engine` | Usage prefix unchanged; passes. |

## Verification

```bash
uv run --no-sync python -c "import yaml, pathlib; [yaml.safe_load(pathlib.Path(p).read_text()) for p in ('.github/workflows/ci.yml', '.github/workflows/release.yaml')]"
make -n db2-test >/dev/null && make -n db2-wheel-check >/dev/null && make -n stubtest | grep -q "vertebra._db2"
uv run --no-sync pytest src/py/tests/unit/tools/test_bench_infrastructure.py -k db_conformance_missing_engine -q --tb=short
```

`make db2-wheel-check` runs at `/flow:finish`.

## Acceptance Criteria

- `db2` is wired once via `EXTENSIONS` and `WHEEL_PACKAGES`, `make db2-test` targets `src/py/tests/unit/db/adapters/db2/`, and `make db2-wheel-check` uses `verify_wheels.py`.
- CI stubtests `vertebra._db2` on every run and gates `conformance-db2` to `amd64` full runs.
- The release workflow builds, smoke-tests, and publishes `vertebra-db2`.

[^makefile]: `Makefile` — Build, stubtest, engine-test, and wheel-check recipes.
[^release-workflow]: `.github/workflows/release.yaml` — Per-package PyPI OIDC trusted publisher matrix.
[^cleanup-makefile]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t16-makefile-compose-lint-and-build.md` — Variable-driven Makefile `EXTENSIONS`, `STUBTEST_MODULES`, and `WHEEL_PACKAGES` composition.
[^cleanup-ci]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t18-ci-call-makefile-targets.md` — Post-cleanup CI delegation to Makefile targets.
