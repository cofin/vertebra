---
type: Task
id: "ch12-tooling-enforcement:t12"
chapter_id: ch12-tooling-enforcement
title: "Collapse four wheel verifiers into one"
description: "Replace verify_oracle_wheel, verify_postgres_wheel, verify_storage_wheel, and the _wheel_verify CLI with one table-driven verify_wheels.py and one Makefile pattern."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "tools/scripts/_wheel_verify.py"
  - "tools/scripts/verify_storage_wheel.py::CompanionWheelSpec"
  - "tools/scripts/verify_oracle_wheel.py"
  - "tools/scripts/verify_postgres_wheel.py"
  - "tools/scripts/build_ci_wheels.py::verify_prebuilt_wheels"
  - "Makefile"
files:
  - "tools/scripts/verify_wheels.py"
  - "tools/scripts/_wheel_verify.py"
  - "tools/scripts/verify_storage_wheel.py"
  - "tools/scripts/verify_oracle_wheel.py"
  - "tools/scripts/verify_postgres_wheel.py"
  - "tools/scripts/build_ci_wheels.py"
  - "Makefile"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py"
  - ".agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md"
  - ".agents/bundles/knowledge/domains/storage/object-storage.md"
  - ".agents/bundles/knowledge/testing/polyglot-test-matrix.md"
  - ".agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md"
  - ".agents/bundles/specs/native-drivers-expansion/**"
  - ".agents/bundles/specs/release-debt-cleanup/**"
tests:
  - "src/py/tests/unit/db/test_optional_driver_wheels.py"
  - "src/py/tests/unit/build/packaging/"
estimated_loc: 500
plan_revision: 2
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
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T03:50:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: wheel-verify
    resource: tools/scripts/_wheel_verify.py
    title: "Shared wheel verification helpers and generic CLI"
  - id: verify-storage
    resource: tools/scripts/verify_storage_wheel.py
    title: "Table-driven companion wheel verifier"
  - id: verify-oracle
    resource: tools/scripts/verify_oracle_wheel.py
    title: "Oracle wheel verifier"
  - id: verify-postgres
    resource: tools/scripts/verify_postgres_wheel.py
    title: "Postgres wheel verifier"
  - id: build-ci-wheels
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel build, install, and verify CLI"
  - id: wheels-test
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Wheel verifier unit tests"
  - id: makefile
    resource: Makefile
    title: "Lint, test, docs, and wheel-check targets"
tags:
  - tools
  - packaging
  - duplication
---

# Collapse four wheel verifiers into one

## Objective & Scope Boundary

Four entry points verify one wheel-isolation contract in 1,075 lines, and the Makefile carries 12 hand-written `*-wheel-check` recipes [^scout]. This task keeps one table-driven verifier and one pattern recipe. The `build_ci_wheels.py verify` CLI stays stable for CI and release [^build-ci-wheels].

## Bounded Read Manifest

- `tools/scripts/verify_storage_wheel.py::CompanionWheelSpec`, `COMPANION_SPECS`, `verify_core_wheel_excludes_companion`, `verify_companion_wheel_contents`, `verify_companion_sdist_contents`, `verify_isolated_venv_contract`, `main` [^verify-storage]
- `verify_oracle_wheel.py::FORBIDDEN_NATIVE_LIBS` and its four `verify_*` functions; `verify_postgres_wheel.py` four `verify_*` functions [^verify-oracle] [^verify-postgres]
- `_wheel_verify.py::main` (standalone mode) and shared helpers `build_dist`, `verify_isolated_wheel_pair`, `verify_standalone_extension_wheel`, `assert_zero_native_linkage` [^wheel-verify]
- `build_ci_wheels.py::verify_prebuilt_wheels` [^build-ci-wheels]
- `Makefile` targets `sqlite-wheel-check` through `bundler-wheel-check`, and `postgres-bench-check` lines naming `verify_postgres_wheel.py` [^makefile]

## Contracts & Edge Cases

- `verify_wheels.py` owns `CompanionWheelSpec` (moved), with oracle and postgres as entries. Add optional fields only where they differ: `forbidden_native_libs: tuple[str, ...] = ()` and `required_entries: tuple[str, ...] = ()`.
- A second table, `STANDALONE_SPECS`, covers sqlite, duckdb, mysql, mssql, redis, valkey with `wheel_glob`, `extension_prefix`, and `forbid_python_files`.
- CLI: `python tools/scripts/verify_wheels.py --package <name> [--wheel-dir DIR] [--sdist-dir DIR]`. It builds when no prebuilt directory is given.
- `_wheel_verify.py` keeps shared helpers and loses `main`. Delete `verify_storage_wheel.py`, `verify_oracle_wheel.py`, `verify_postgres_wheel.py`.
- `build_ci_wheels.py::verify_prebuilt_wheels` calls `verify_wheels` functions; its CLI flags stay unchanged.
- Makefile: `WHEEL_PACKAGES := storage bigquery spanner bundler oracle postgres sqlite duckdb mysql mssql redis valkey`, `.PHONY: $(addsuffix -wheel-check,$(WHEEL_PACKAGES))`, one `%-wheel-check:` pattern recipe with a `## Build and verify one companion wheel (PKG-wheel-check)` help comment. `core-wheel-check` stays explicit.
- `postgres-bench-check` stops naming the deleted script (`t16` removes its lint lines).
- If `native-drivers-expansion` has landed `verify_db2_wheel.py` or sibling scripts, fold them in as table entries in this task.
- Class `equivalent`: every package checks the same contract.
- Update every reference to the three deleted scripts in the same commit, because `review_setup validate` fails on a `sources:` resource or Markdown link to a missing file. Run `git grep -n -E 'verify_(oracle|postgres|storage)_wheel\.py' -- .agents AGENTS.md ':!.agents/bundles/log.md'` and rewrite each hit to `tools/scripts/verify_wheels.py`:
  - `knowledge/domains/frontend/packaging-and-pgo.md`: the `verify_postgres_wheel.py` source, footnote, and link.
  - `knowledge/domains/storage/object-storage.md`: the `verify_storage_wheel.py::main` source becomes `tools/scripts/verify_wheels.py::main`, with its footnote and link.
  - `knowledge/testing/polyglot-test-matrix.md`: the `verify_postgres_wheel.py` source, footnote, and table link.
  - `knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md`: the prose list of verifier scripts.
  - `specs/native-drivers-expansion/**` and this spec's chapter files: each `sources:` resource and footnote that names a deleted script.
  - `tools/scripts/_wheel_verify.py` stays, so sources that cite it stay. `.agents/bundles/log.md` and `docs/changelog/` keep their historical text.
- Then run `uv run --no-sync python -m tools.scripts.review_setup validate` and confirm exit 0.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Clean companion archives | Fixture wheels per package | Accepted |
| Leaked stub, leaked `.py`, missing stub, duplicate `.so` | Fixture wheels | Rejected with the same message class as before |
| Oracle forbidden native lib | Fixture wheel linking `libclntsh` | Rejected |
| Make dry run | `make -n sqlite-wheel-check oracle-wheel-check` | One `verify_wheels.py --package` call each |
| Stale references | `git grep -n -E 'verify_(oracle\|postgres\|storage)_wheel\.py' -- .agents AGENTS.md ':!.agents/bundles/log.md'` | No hits |

## Verification

```bash
uv run --no-sync ruff check tools/scripts && uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py -q --tb=short && make -n sqlite-wheel-check oracle-wheel-check postgres-wheel-check storage-wheel-check >/dev/null && uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- Only `verify_wheels.py` and `_wheel_verify.py` remain among wheel verifier scripts.
- `build_ci_wheels.py verify --help` output is unchanged.
- No bundle `sources:` entry, footnote, or link names a deleted verifier script.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^wheel-verify]: `tools/scripts/_wheel_verify.py` — Shared wheel verification helpers and generic CLI.
[^verify-storage]: `tools/scripts/verify_storage_wheel.py` — Table-driven companion wheel verifier.
[^verify-oracle]: `tools/scripts/verify_oracle_wheel.py` — Oracle wheel verifier.
[^verify-postgres]: `tools/scripts/verify_postgres_wheel.py` — Postgres wheel verifier.
[^build-ci-wheels]: `tools/scripts/build_ci_wheels.py` — CI wheel build, install, and verify CLI.
[^wheels-test]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Wheel verifier unit tests.
[^makefile]: `Makefile` — Lint, test, docs, and wheel-check targets.
