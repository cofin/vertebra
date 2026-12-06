---
type: Task
id: "ch11-tests-core:t05"
chapter_id: ch11-tests-core
title: "Audit and cut remaining export pins and weak asserts"
description: "Sweep the chapter test tree for the remaining re-export identity pins, absence asserts, and existence-only tests that the scout counted but did not list."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t01"
  - "ch11-tests-core:t02"
  - "ch11-tests-core:t03"
read_set:
  - src/py/tests/unit/
  - src/py/tests/integration/
  - .agents/skills/review-core/references/test-strength.md
files:
  - src/py/tests/unit/agent/
  - src/py/tests/unit/build/
  - src/py/tests/unit/cli/
  - src/py/tests/unit/codegen/
  - src/py/tests/unit/docs/
  - src/py/tests/unit/embeddings/
  - src/py/tests/unit/ffi/
  - src/py/tests/unit/framework/
  - src/py/tests/unit/server/
  - src/py/tests/unit/storage/
  - src/py/tests/unit/telemetry/
  - src/py/tests/unit/tools/
  - src/py/tests/unit/utils/
  - src/py/tests/unit/test_utils_init.py
  - src/py/tests/unit/test_utils_json.py
  - src/py/tests/unit/test_utils_misc.py
  - src/py/tests/integration/
tests:
  - src/py/tests/unit/agent/
  - src/py/tests/unit/framework/
  - src/py/tests/unit/server/
  - src/py/tests/unit/utils/
estimated_loc: 300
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
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: test-strength
    resource: .agents/skills/review-core/references/test-strength.md
    title: "Strong and weak test criteria and canonical test layout"
tags:
  - tests
  - tombstones
  - audit
---

# Audit and cut remaining export pins and weak asserts

## Objective & Scope Boundary

The scout counted about 180 `mod.X is X` identity asserts, 53 `not hasattr` asserts, 23 `__all__` membership asserts, and 21 tests whose asserts are all `is not None` or `callable`. Only a sample was listed. Find and cut the rest across the chapter scope [^scout-tests-other] [^test-strength].

Scope: every directory under `src/py/tests/` except `unit/db/` and `unit/extensions/`. Class: `equivalent`.

## Bounded Read Manifest

Run these searches and review each hit in context:

```bash
git grep -n -E "assert not hasattr\(" -- src/py/tests ':!src/py/tests/unit/db' ':!src/py/tests/unit/extensions'
git grep -n -E "assert [a-z_]+\.[A-Za-z_]+ is [A-Za-z_]+$" -- src/py/tests ':!src/py/tests/unit/db' ':!src/py/tests/unit/extensions'
git grep -n -E "in [a-z_.]*__all__" -- src/py/tests ':!src/py/tests/unit/db' ':!src/py/tests/unit/extensions'
git grep -n -E "assert callable\(|is not None$" -- src/py/tests ':!src/py/tests/unit/db' ':!src/py/tests/unit/extensions'
```

## Contracts & Edge Cases

- Cut a line when it only asserts a removed name is absent, a re-export is identical, a name is in `__all__`, or a value exists. Delete the whole test when nothing else remains.
- Keep a re-export identity assert when it is the only test that a documented package-level name resolves, for example the names PA-18 keeps at package level. Keep one parametrized test per package for that, not one assert per test.
- Keep `is not None` when the next lines read fields from the value; it narrows the type for mypy.
- Keep everything in the chapter keep list: `importorskip`, `skipif`, `test_freethreaded_gil.py` thread tests, `test_import_map.py` parity tests, `docs/test_examples.py`, conformance apps, subprocess import-isolation tests, and the root `conftest.py` SHM sweep.
- Do not touch `unit/test_import_boundaries.py`; chapter 12 owns its deletion.
- Stop at about 300 deleted lines. If more remain, list the files in the commit body for a follow-up task rather than growing this one.

## Test Matrix

| Area | Expectation |
| --- | --- |
| each directory edited | passes; only deleted tests leave the collected count |

## Verification

```bash
uv run --no-sync ruff check src/py/tests && uv run --no-sync ruff format --check src/py/tests
uv run --no-sync pytest src/py/tests/unit src/py/tests/integration --collect-only -q
uv run --no-sync pytest $(git diff --name-only HEAD -- src/py/tests | grep -E '/test_.*\.py$') -n auto -q --tb=short
```

## Acceptance Criteria

- `git grep -c -E "assert not hasattr\(" -- src/py/tests ':!src/py/tests/unit/db' ':!src/py/tests/unit/extensions'` drops to the kept cases only, each listed in the commit body with its keep reason.
- No test in scope is left with zero asserts unless it uses `pytest.raises` or a mock `assert_*` call.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria and canonical test layout.
