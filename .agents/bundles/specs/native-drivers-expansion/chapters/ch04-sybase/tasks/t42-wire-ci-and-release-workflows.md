---
type: Task
id: "ch04-sybase:t42"
chapter_id: ch04-sybase
title: "Wire GitHub Actions ci.yml and release.yaml rows"
description: "Add vertebra-sybase paths, the stubtest entry, the full-lane container matrix row, and release matrix entries to ci.yml and release.yaml."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch04-sybase:t41"
read_set:
  - ".github/workflows/ci.yml:65-85"
  - ".github/workflows/ci.yml:152-165"
  - ".github/workflows/ci.yml:438-445"
  - ".github/workflows/release.yaml:155-170"
  - ".github/workflows/release.yaml:322-398"
  - ".github/workflows/release.yaml:525-538"
  - "src/py/tests/unit/test_bench_infrastructure.py::test_ci_workflow_defines_db_conformance_matrix_and_oracle_job"
files:
  - .github/workflows/ci.yml
  - .github/workflows/release.yaml
  - src/py/tests/unit/test_bench_infrastructure.py
tests:
  - "src/py/tests/unit/test_bench_infrastructure.py::test_ci_workflow_defines_db_conformance_matrix_and_oracle_job"
estimated_loc: 40
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: ci-workflow
    resource: .github/workflows/ci.yml
    title: "Path filters, db_matrix, and stubtest checks"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Per-package wheel build, smoke check, and PyPI publish matrix"
  - id: bench-infra-test
    resource: src/py/tests/unit/test_bench_infrastructure.py
    title: "Exact full and PR db_matrix assertions for ci.yml"
tags:
  - sybase
  - wiring
  - ci
  - release
---

# Wire GitHub Actions ci.yml and release.yaml rows

## Objective & Scope Boundary

Follow the `mssql` entries; the live container job runs only in the full lane per the open decision. [^ci-workflow] [^release-workflow]

## Bounded Read Manifest

- `.github/workflows/ci.yml:65-85`
- `.github/workflows/ci.yml:152-165`
- `.github/workflows/ci.yml:438-445`
- `.github/workflows/release.yaml:155-170`
- `.github/workflows/release.yaml:322-398`
- `.github/workflows/release.yaml:525-538`
- `src/py/tests/unit/test_bench_infrastructure.py::test_ci_workflow_defines_db_conformance_matrix_and_oracle_job`

## Contracts & Edge Cases

- `ci.yml`: `'src/rs/vertebra-sybase/**'` in the `db_code` filter; `vertebra._sybase` in the `find_spec` and `mypy.stubtest` lines; `{"engine":"sybase","package":"sybase","version":"","python-version":"3.12"}` appended at the end of the full `db_matrix` only (after the `mongodb` `3.14t` row, same key order), with `SYBASE_STARTUP_TIMEOUT: "300"` where that lane sets engine env.
- `release.yaml`: wheel matrix entry (`name: sybase`, `path: src/rs/vertebra-sybase`, `module: vertebra._sybase`, `exports: SyncSybaseClient AsyncSybaseClient`), the sdist loop, the combined install line, the import smoke dictionary, and the `upload_pypi` matrix.
- `test_bench_infrastructure.py` [^bench-infra-test]: in `test_ci_workflow_defines_db_conformance_matrix_and_oracle_job`, append `{"engine": "sybase", "package": "sybase", "version": "", "python-version": "3.12"}` to the end of the `full_rows` expected list; leave the PR engine set unchanged.
- Follow the root spec's PyPI First-Release Bootstrap section before the first release tag.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| YAML | Both workflows | Parse with `yaml.safe_load` |
| Full matrix only | `db_matrix` lines | `sybase` appears in the full line, not the lean line |
| Exact matrix assertions | `test_ci_workflow_defines_db_conformance_matrix_and_oracle_job` | Passes with the appended `sybase` full row and an unchanged PR set |
| Release parity | `release.yaml` | `sybase` in build, sdist, smoke, and upload |

## Verification

```bash
uv run --no-sync python -c "import pathlib, yaml; ci = pathlib.Path('.github/workflows/ci.yml').read_text(); rel = pathlib.Path('.github/workflows/release.yaml').read_text(); yaml.safe_load(ci); yaml.safe_load(rel); assert 'vertebra._sybase' in ci and 'src/rs/vertebra-sybase/**' in ci; assert rel.count('sybase') >= 5"
uv run --no-sync pytest src/py/tests/unit/test_bench_infrastructure.py::test_ci_workflow_defines_db_conformance_matrix_and_oracle_job -q
```

## Acceptance Criteria

- [ ] Both workflows parse; `ci.yml` stubtests `vertebra._sybase` and keeps the container row in the full lane.
- [ ] `release.yaml` builds, smoke-tests, packages, and publishes `vertebra-sybase`.

[^ci-workflow]: `.github/workflows/ci.yml` — Path filters, db_matrix, and stubtest checks.
[^release-workflow]: `.github/workflows/release.yaml` — Per-package wheel build, smoke check, and PyPI publish matrix.
[^bench-infra-test]: `src/py/tests/unit/test_bench_infrastructure.py` — Exact full and PR `db_matrix` assertions for `ci.yml`.
