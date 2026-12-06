---
type: Task
id: "ch10-tests-data:t45"
chapter_id: ch10-tests-data
title: "Split SQLSpec dispatch, stacks, proxy, and provider tests"
description: "Split the driver dispatch suite and move the stacks, proxy, provider, ADK, and config-generics tests into extensions/sqlspec/."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t44"
read_set:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
  - src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
  - src/py/tests/unit/extensions/sqlspec/test_arrow.py
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
  - src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
  - src/py/tests/unit/extensions/sqlspec/test_arrow.py
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_adk.py
  - src/py/tests/unit/extensions/sqlspec/test_reconcile.py
  - src/py/tests/unit/extensions/sqlspec/test_config_generics.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
  - src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
  - src/py/tests/unit/extensions/sqlspec/test_arrow.py
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_adk.py
  - src/py/tests/unit/extensions/sqlspec/test_reconcile.py
  - src/py/tests/unit/extensions/sqlspec/test_config_generics.py
estimated_loc: 7000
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
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix cited source paths"
tags:
  - tests
  - sqlspec
  - layout
---

# Split SQLSpec dispatch, stacks, proxy, and provider tests

## Objective & Scope Boundary

Mirror `vertebra/extensions/sqlspec/` modules in `extensions/sqlspec/`. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py`
- `src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py`
- `src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py`
- `src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py`
- `src/py/tests/unit/extensions/test_drop_in_names_and_generics.py`
- `src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py`
- `src/py/tests/unit/extensions/sqlspec/test_driver.py`
- `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py`
- `src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py`
- `src/py/tests/unit/extensions/sqlspec/test_events.py`
- `src/py/tests/unit/extensions/sqlspec/test_arrow.py`
- `src/py/tests/unit/extensions/sqlspec/test_stacks.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_sqlspec_driver_dispatch.py`: dispatch tests to `test_driver.py`, cache-hit tests to `test_cache_hit.py`, data-dictionary tests to `test_data_dictionary.py`, changefeed tests to `test_events.py`, `select_to_arrow` tests to `test_arrow.py`.
- `test_sqlspec_*` tests in `test_sqlspec_vtb_stacks.py` go to `test_stacks.py`.
- `test_sqlspec_shm_proxy.py` and the SQLSpec half of `test_sqlalchemy_and_sqlspec_broker_proxy.py` go to `test_proxy.py` and `test_provider.py` by the class under test.
- `test_sqlspec_*` tests in `test_drop_in_names_and_generics.py` go to `test_config_generics.py`. The ADK and reconcile remainder of `test_extensions_cache_adk_and_events.py` goes to `test_adk.py` and `test_reconcile.py`.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suite | `pytest src/py/tests/unit/extensions/sqlspec/` | Pass with the moved count. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/ -q --tb=short -n auto
```

## Acceptance Criteria

- `test_sqlspec_driver_dispatch.py`, `test_sqlspec_vtb_stacks.py`, and `test_sqlspec_shm_proxy.py` no longer exist.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
