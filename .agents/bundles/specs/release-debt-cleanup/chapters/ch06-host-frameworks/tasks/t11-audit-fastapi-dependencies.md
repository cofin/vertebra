---
type: Task
id: "ch06-host-frameworks:t11"
chapter_id: ch06-host-frameworks
title: "Audit and cut fastapi/dependencies.py"
description: "Audit the unaudited FastAPI dependency module for R1-R5 debt and cut what the chapter keep list allows."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/fastapi/dependencies.py"
files:
  - src/py/vertebra/extensions/fastapi/dependencies.py
tests:
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
estimated_loc: 120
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
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - audit
  - fastapi
---

# Audit and cut fastapi/dependencies.py

## Objective & Scope Boundary

The scout counted 37 `getattr` calls in `fastapi/dependencies.py` but did not audit the module [^scout]. Read it and apply R1 to R4 from the root spec [^root-spec]:

- R1: delete `getattr`, `hasattr`, `isinstance`, and `callable` checks on values our code creates. Replace `Any` on our own types.
- R2: remove `except Exception` and `suppress(Exception)` around our own code.
- R3: merge near-verbatim copies inside the module.
- R4: delete private symbols with no caller, proven with `git grep -n -F`.

## Bounded Read Manifest

- `fastapi/dependencies.py` (543 lines).
- `fastapi/fastpath.py` call sites that import from it (`git grep -n 'dependencies import' -- src/py/vertebra/extensions/fastapi`).

## Contracts & Edge Cases

- Limit: the chapter keep list in `spec.md` section 2. Probes on FastAPI `Dependant`, `params`, routes, and the user's endpoint callables stay; FastAPI is the host.
- Any change to a name in the module `__all__` or to a documented behavior stops the cut. Record it under `Root Spec Issues` in `planner-notes.md` through `/flow:revise`.
- Record each removed pattern and its count in `verification_evidence`.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Dependency resolution on direct fastpath | `test_fastapi_plugin.py` | Passes unchanged |
| Tests relying on removed guards | same file | Rewritten onto real FastAPI objects |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_fastapi_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- Every remaining `getattr`/`hasattr` in the module reads a FastAPI or user object.
- No public name changes.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
