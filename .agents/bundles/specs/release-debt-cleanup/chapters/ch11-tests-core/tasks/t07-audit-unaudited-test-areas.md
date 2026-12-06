---
type: Task
id: "ch11-tests-core:t07"
chapter_id: ch11-tests-core
title: "Audit and cut unaudited test areas"
description: "Apply the R7 test-signal rules to embeddings, codegen, data-app benchmark tests, integration/db, and pytest.skip sites that the scout did not reach."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/embeddings/
  - src/py/tests/unit/codegen/
  - src/py/tests/unit/tools/test_data_apps_frameworks.py
  - src/py/tests/unit/tools/test_data_apps_gateways.py
  - src/py/tests/unit/tools/test_data_apps_grpc.py
  - src/py/tests/unit/tools/test_data_apps_native.py
  - src/py/tests/integration/db/
  - .agents/skills/review-core/references/test-strength.md
files:
  - src/py/tests/unit/embeddings/
  - src/py/tests/unit/codegen/
  - src/py/tests/unit/tools/test_data_apps_frameworks.py
  - src/py/tests/unit/tools/test_data_apps_gateways.py
  - src/py/tests/unit/tools/test_data_apps_grpc.py
  - src/py/tests/unit/tools/test_data_apps_native.py
  - src/py/tests/integration/db/
tests:
  - src/py/tests/unit/embeddings/
  - src/py/tests/unit/codegen/
  - src/py/tests/unit/tools/
estimated_loc: 200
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
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R7, and Owner Approval Register"
tags:
  - tests
  - audit
  - test-signal
---

# Audit and cut unaudited test areas

## Objective & Scope Boundary

The scout stopped before auditing `unit/embeddings/`, `unit/codegen/`, `unit/tools/test_data_apps_*.py`, most of `integration/db/`, and the 48 `pytest.skip(` sites. Apply root R7 to them: delete tombstone, structure-pin, existence-only, and config-pin tests, and parametrize twins [^scout-tests-other] [^root-spec].

Class: `equivalent`.

## Bounded Read Manifest

- Every file in `files:`.
- `git grep -n "pytest.skip(" -- src/py/tests ':!src/py/tests/unit/db' ':!src/py/tests/unit/extensions'`

## Contracts & Edge Cases

- Patterns to cut: `assert not hasattr`, re-export identity, `__all__` membership, sole `is not None` or `callable` asserts, `read_text` or `inspect.getsource` over repo sources, and siblings that differ only in literals.
- `pytest.skip(` calls: each needs a reason string that names the missing dependency, platform, or service. Add the reason where it is missing. Turn an unconditional skip at the top of a test into `@pytest.mark.skipif(<condition>, reason=...)`.
- `integration/db/test_driver_conformance.py` and every `test_*_native.py` are live conformance suites. Change only clear tombstones there; never change conformance assertions or markers.
- Keep list applies: `importorskip`, `skipif`, conformance markers, and `test_postgres_benchmarks.py`.
- Stop at about 200 deleted lines; list anything further in the commit body.

## Test Matrix

| Area | Expectation |
| --- | --- |
| `unit/embeddings`, `unit/codegen`, `unit/tools/test_data_apps_*` | pass |
| `integration/db` | collects; live tests still skip cleanly without containers |

## Verification

```bash
uv run --no-sync ruff check src/py/tests && uv run --no-sync ruff format --check src/py/tests
uv run --no-sync pytest src/py/tests/unit/embeddings src/py/tests/unit/codegen src/py/tests/unit/tools/test_data_apps_frameworks.py src/py/tests/unit/tools/test_data_apps_gateways.py src/py/tests/unit/tools/test_data_apps_grpc.py src/py/tests/unit/tools/test_data_apps_native.py -n auto -q --tb=short
uv run --no-sync pytest src/py/tests/integration/db --collect-only -q
```

## Acceptance Criteria

- Every `pytest.skip(` in scope carries a reason string.
- The commit body lists each audited file with "cut N tests" or "no change".

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria and canonical test layout.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R7, and Owner Approval Register.
