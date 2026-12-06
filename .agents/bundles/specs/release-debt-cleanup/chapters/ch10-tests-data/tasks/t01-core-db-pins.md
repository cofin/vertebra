---
type: Task
id: "ch10-tests-data:t01"
chapter_id: ch10-tests-data
title: "Delete core db tombstone and structure-pin tests"
description: "Remove removed-symbol and structure-pin tests from the shared db test files."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_cloud_dialers.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_cloud_dialers.py
tests:
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_cloud_dialers.py
estimated_loc: 350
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
  - database
  - tombstones
---

# Delete core db tombstone and structure-pin tests

## Objective & Scope Boundary

Delete tombstone tests and runtime structure pins from the five shared db test files. Behavior tests and source scanners stay. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py`
- `src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py`
- `src/py/tests/unit/db/test_db_unified_driver_contracts.py`
- `src/py/tests/unit/db/test_dbapi_standalone.py`
- `src/py/tests/unit/db/test_cloud_dialers.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Delete `test_db_capabilities_and_purity_gates.py::test_notification_source_legacy_symbol_cleanly_removed`, `::test_queue_store_and_claimed_job_legacy_symbols_cleanly_removed`, and `::test_native_cursor_superseded_symbols_removed` with its `_NATIVE_CURSOR_REMOVED_SYMBOLS` table.
- Delete `test_dbapi_standalone.py::test_removed_async_cursor_class_raises_import_error` and `::test_removed_sync_dbapi_symbols_raise_import_error`.
- Strip the `not hasattr` lines from `test_cloud_dialers.py::test_cloud_dialers_remove_legacy_driver_helpers_and_validate_configs`, keep its config validation asserts, and rename it `test_cloud_dialers_validate_configs`.
- In `test_db_drivers_channels_and_dialers.py::test_channel_bus_clean_break_imports`, keep the `ServerChannelBus is ChannelBus` re-export identity and drop removed-name asserts.
- Rename `test_dbapi_exception_names_are_native_classes_after_cleanup` to `test_dbapi_exception_names_are_native_classes`; its PEP 249 identity check stays.
- Audit the remaining `assert not hasattr(`, `__slots__`, and `assert issubclass(` sites in these five files with the pin rules in the chapter spec.
- Leave every test that reads source text, an AST, `inspect.getsource`, or a repository file. Tasks `t28` and `t29` collect those for PA-26.
- Keep everything on the chapter keep list[^chapter-spec]: boundary `raises(ValueError|TypeError)`, `MissingDependencyError` with `sys.modules[...] = None`, subprocess lazy-import tests, and capability-protocol `isinstance` tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Tombstone removed | `git grep -n 'cleanly_removed\|superseded_symbols_removed' src/py/tests/unit/db` | No hits. |
| Behavior kept | Targeted pytest | Passes; test count drops only by deleted tests. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py src/py/tests/unit/db/test_db_unified_driver_contracts.py src/py/tests/unit/db/test_dbapi_standalone.py src/py/tests/unit/db/test_cloud_dialers.py -q --tb=short -n auto
```

## Acceptance Criteria

- No test in the five files asserts that a removed name stays absent.
- No runtime `__slots__` pin remains in the five files.
- Source-scanner tests are untouched.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
