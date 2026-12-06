---
type: Task
id: "ch06-host-frameworks:t12"
chapter_id: ch06-host-frameworks
title: "Audit and cut Litestar queue backends"
description: "Audit litestar/queues backend.py and shm_backend.py for R1-R5 debt, merge the duplicated _parse_dt, and cut what the keep list allows."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t08"
read_set:
  - "src/py/vertebra/extensions/litestar/queues/backend.py"
  - "src/py/vertebra/extensions/litestar/queues/shm_backend.py"
  - "src/py/vertebra/extensions/litestar/queues/config.py"
files:
  - src/py/vertebra/extensions/litestar/queues/backend.py
  - src/py/vertebra/extensions/litestar/queues/shm_backend.py
  - src/py/vertebra/extensions/litestar/queues/config.py
tests:
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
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
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - audit
  - litestar
  - queues
---

# Audit and cut Litestar queue backends

## Objective & Scope Boundary

The scout read only the outline of `litestar/queues/backend.py` (1,247 lines) and `shm_backend.py` (1,605 lines) [^scout]. Both define `_parse_dt`. Move one `_parse_dt` into `backend.py` and import it in `shm_backend.py`. Then audit both files for R1 to R4 from the root spec [^root-spec] and cut within the keep list.

## Bounded Read Manifest

- `litestar/queues/backend.py`, `shm_backend.py`, `config.py`.
- `git grep -n '_parse_dt' -- src/py/vertebra/extensions/litestar/queues`.

## Contracts & Edge Cases

- Probes on `litestar_queues` objects and user task callables stay.
- `except BaseException` blocks that release a lease or roll back and re-raise stay (root invariant).
- If either file stays above 1,000 lines after the cuts, record its split seams in `verification_evidence` and report them through `/flow:revise`. Do not split in this task.
- Public queue class names and signatures do not change.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| `_parse_dt` with ISO string, `datetime`, and `None` | `test_litestar_ecosystem_queues.py` | Same values as before |
| Enqueue, dequeue, and status through both backends | same file | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `_parse_dt` is defined once.
- Each removed guard is on a value our code produces.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
