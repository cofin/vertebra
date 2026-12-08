---
type: Task
id: "ch10-tests-data:t32"
chapter_id: ch10-tests-data
title: "Split Oracle, MySQL, and MSSQL tests into engine directories"
description: "Move Oracle doubles and split Oracle, MySQL, and MSSQL test files into db/adapters/{oracle,mysql,mssql}/ and switch Makefile targets to directories."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t31"
read_set:
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - src/py/tests/unit/db/oracle_test_doubles.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/test_bench_infrastructure.py
  - Makefile
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - src/py/tests/unit/db/oracle_test_doubles.py
  - src/py/tests/unit/db/adapters/oracle/__init__.py
  - src/py/tests/unit/db/adapters/oracle/_doubles.py
  - src/py/tests/unit/db/adapters/oracle/test_config.py
  - src/py/tests/unit/db/adapters/oracle/test_core.py
  - src/py/tests/unit/db/adapters/oracle/test_cursor.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_pipeline.py
  - src/py/tests/unit/db/adapters/oracle/test_notify.py
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/adapters/mysql/__init__.py
  - src/py/tests/unit/db/adapters/mysql/conftest.py
  - src/py/tests/unit/db/adapters/mysql/test_config.py
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
  - src/py/tests/unit/db/adapters/mysql/test_cursor.py
  - src/py/tests/unit/db/adapters/mysql/test_pipeline.py
  - src/py/tests/unit/db/adapters/mssql/__init__.py
  - src/py/tests/unit/db/adapters/mssql/conftest.py
  - src/py/tests/unit/db/adapters/mssql/test_config.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/mssql/test_cursor.py
  - src/py/tests/unit/db/adapters/mssql/test_pipeline.py
  - Makefile
  - src/py/tests/unit/test_bench_infrastructure.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/db/adapters/oracle/
  - src/py/tests/unit/db/adapters/mysql/
  - src/py/tests/unit/db/adapters/mssql/
estimated_loc: 2000
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 96866faf
last_reviewed_commit: bc69d87d
verification_evidence: "Oracle, MySQL, and MSSQL tests moved/split + Makefile updated; 9187 collected, 1201 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 96866faf
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: makefile
    resource: Makefile
    title: "Engine test targets that name test files"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix with cited test source paths"
tags:
  - tests
  - database
  - layout
---

# Split Oracle, MySQL, and MSSQL tests into engine directories

## Objective & Scope Boundary

Move `oracle_test_doubles.py` and split the Oracle, MySQL, and MSSQL db test files into `db/adapters/{oracle,mysql,mssql}/`, updating Makefile targets and references in the same commit. This task follows the chapter rules[^chapter-spec] and the root spec[^root-spec].

## Bounded Read Manifest

- Oracle, MySQL, and MSSQL files in `files:`
- `Makefile` `oracle-test`, `mysql-test`, and `mssql-test` targets[^makefile]
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`[^test-matrix]

## Contracts & Edge Cases

- Create empty `__init__.py` in `db/adapters/oracle/`, `db/adapters/mysql/`, and `db/adapters/mssql/`.
- Oracle:
  - `oracle_test_doubles.py` -> `db/adapters/oracle/_doubles.py`; rewrite all importers in db and extensions.
  - `test_oracle_adapter.py`: `test_oracle_config_*` and URL tests -> `test_config.py`; bind, codec, vector, and UUID tests -> `test_core.py`; `test_*cursor*` -> `test_cursor.py`; driver, pool, relay, and lease tests -> `test_driver.py`; pipeline tests -> `test_pipeline.py`.
  - `test_oracle_context_notify_and_queues.py`: notification tests -> `test_notify.py`, queue tests -> `test_queue.py`, session-context tests -> `test_driver.py`.
  - If `test_bench_infrastructure.py` still asserts the old Oracle paths in `make -n oracle-test` output, point it at `src/py/tests/unit/db/adapters/oracle`.
- MySQL and MSSQL:
  - Route by subject: config, URL, TLS, and cloud-auth tests -> `test_config.py`; driver and pool tests -> `test_driver.py`; native cursor tests -> `test_cursor.py`; pipeline tests -> `test_pipeline.py`.
  - Move `mysql_server` and shared fixtures to each engine's `conftest.py`, keeping `scope="module"`.
- Update Makefile `oracle-test`, `mysql-test`, and `mssql-test` to run their engine directories[^makefile].
- Move test functions verbatim and update every reference to each moved file (`git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'`), including `polyglot-test-matrix.md`[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Count preserved | `pytest src/py/tests/unit/db --collect-only -q \| tail -1` before vs after | Equal. |
| Makefile targets | `make -n oracle-test mysql-test mssql-test` | Reference engine directories. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle src/py/tests/unit/db/adapters/mysql src/py/tests/unit/db/adapters/mssql -q --tb=short -n auto
make -n oracle-test mysql-test mssql-test >/dev/null
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- Oracle, MySQL, and MSSQL tests live in their mirrored engine directories with `__init__.py` present.
- `oracle-test`, `mysql-test`, and `mssql-test` targets and bundle references point at the new paths.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^makefile]: `Makefile` — Engine test targets that name test files.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix with cited test source paths.
