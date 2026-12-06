---
type: Task
id: "ch10-tests-data:t04"
chapter_id: ch10-tests-data
title: "Delete relational SQLSpec adapter structure pins"
description: "Remove normalizer tombstones, slots pins, and upstream-base pins from the four-engine SQLSpec adapter suite."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
estimated_loc: 600
plan_revision: 1
plan_commit: 83450587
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
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
tags:
  - tests
  - sqlspec
  - tombstones
---

# Delete relational SQLSpec adapter structure pins

## Objective & Scope Boundary

Strip tombstone and structure-pin tests from the SQLite, MySQL, MSSQL, and DuckDB SQLSpec adapter suite. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Delete `test_{sqlite,mysql,mssql,duckdb}_adapter_holds_no_parameter_normalizers`.
- Delete `test_{sqlite,mysql,mssql,duckdb}_adapter_classes_declare_slots_and_typed_surface`.
- In `test_{sqlite,mysql,mssql}_adk_upstream_bases_config_slots_and_missing_dependency`, delete the `issubclass` and slots lines, keep the config and `MissingDependencyError` assertions, and rename each to `test_<engine>_adk_config_and_missing_dependency`.
- In `test_{sqlite,mysql,mssql,duckdb}_events_litestar_slots_and_reconcile_hooks`, delete the slots lines and rename to `test_<engine>_events_litestar_reconcile_hooks`.
- Rewrite `test_relational_adapters_lazy_pep562_exports` to one identity check per name against its defining module.
- When a test mixes a pin with behavior assertions, delete only the pin lines and keep the test.
- Leave every test that reads source text, an AST, `inspect.getsource`, or a repository file. Tasks `t28` and `t29` collect those for PA-26.
- Keep everything on the chapter keep list[^chapter-spec]: boundary `raises(ValueError|TypeError)`, `MissingDependencyError` with `sys.modules[...] = None`, subprocess lazy-import tests, and capability-protocol `isinstance` tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Pins removed | `git grep -n 'holds_no_parameter_normalizers\|declare_slots_and_typed_surface' src/py/tests/unit/extensions` | No hits in this file. |
| Suite passes | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py -q --tb=short -n auto
```

## Acceptance Criteria

- The four-engine suite holds no slots, normalizer, or upstream-base pins.
- ADK `MissingDependencyError` coverage stays for every engine.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
