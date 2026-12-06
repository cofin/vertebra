---
type: Task
id: "ch06-host-frameworks:t12"
chapter_id: ch06-host-frameworks
title: "Deduplicate Litestar queue backend helpers and CAS loops"
description: "Reuse backend.py _ensure_utc and _parse_dt in shm_backend.py and extract _cas_task_record across the six control-plane CAS methods in shm_backend.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t08"
read_set:
  - "src/py/vertebra/extensions/litestar/queues/backend.py"
  - "src/py/vertebra/extensions/litestar/queues/shm_backend.py"
files:
  - src/py/vertebra/extensions/litestar/queues/backend.py
  - src/py/vertebra/extensions/litestar/queues/shm_backend.py
tests:
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
estimated_loc: 120
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: e68efd92
last_reviewed_commit: null
verification_evidence: "_ensure_utc/_parse_dt reused + _cas_task_record extracted (backend.py 1256L, shm_backend.py 1556L seams logged), 29 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: e68efd92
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

# Deduplicate Litestar queue backend helpers and CAS loops

## Objective & Scope Boundary

Apply the targeted R3 cuts verified in `litestar/queues/backend.py` and `shm_backend.py` [^scout] [^root-spec]. `litestar/queues/config.py` is clean and stays untouched. Class: `equivalent`. Requirement: R3.

## Bounded Read Manifest

- `litestar/queues/backend.py`: `_ensure_utc` and `_parse_dt`.
- `litestar/queues/shm_backend.py:71-86`: duplicate `_parse_dt` and `_fmt_dt`.
- `litestar/queues/shm_backend.py:1162-1306`: the six control-plane CAS update methods.

## Contracts & Edge Cases

- `shm_backend.py:71-86`: delete the duplicate `_parse_dt`, import `_ensure_utc` and `_parse_dt` from `backend.py`, and simplify `_fmt_dt` using `_ensure_utc`.
- `shm_backend.py:1162-1306`: extract `_cas_task_record(self, task_id, mutator, *, max_attempts=1, notify=False)` to unify the six control-plane CAS methods (~80-line reduction).
- Probes on `litestar_queues` objects and user task callables stay.
- `except BaseException` blocks that release a lease or roll back and re-raise stay (root invariant).
- If either file stays above 1,000 lines after the cuts, record its split seams in `verification_evidence` and report them through `/flow:revise`. Do not split in this task.
- Public queue class names and signatures do not change.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| `_parse_dt` and `_fmt_dt` with ISO string, `datetime`, and `None` | `test_litestar_ecosystem_queues.py` | Same values as before |
| Enqueue, dequeue, retry, cancel, and status CAS updates through both backends | same file | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `_parse_dt` is defined once in `backend.py` and imported by `shm_backend.py`.
- The six control-plane CAS methods in `shm_backend.py` delegate to `_cas_task_record`.
- The Verification commands pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
