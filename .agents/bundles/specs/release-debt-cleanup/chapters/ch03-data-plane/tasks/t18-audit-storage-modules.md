---
type: Task
id: "ch03-data-plane:t18"
chapter_id: ch03-data-plane
title: "Audit and cut storage helper modules"
description: "Audit storage/{_files,_arrow,_streaming,_config,_secrets}.py for R1-R5 patterns, keeping BaseException rollback blocks in _files.py."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t09"
read_set:
  - "src/py/vertebra/storage/_files.py"
  - "src/py/vertebra/storage/_arrow.py"
  - "src/py/vertebra/storage/_streaming.py"
  - "src/py/vertebra/storage/_config.py"
  - "src/py/vertebra/storage/_secrets.py"
files:
  - src/py/vertebra/storage/_files.py
  - src/py/vertebra/storage/_arrow.py
  - src/py/vertebra/storage/_streaming.py
  - src/py/vertebra/storage/_config.py
  - src/py/vertebra/storage/_secrets.py
tests:
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_multicloud_storage.py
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
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: storage-files
    resource: src/py/vertebra/storage/_files.py
    title: "Storage file handles"
tags:
  - storage
  - audit
---

# Audit and cut storage helper modules

## Objective & Scope Boundary

The scout did not audit these files[^scout]. Read them and cut what R1 to R5 cover.

## Bounded Read Manifest

- `storage/_files.py`[^storage-files], `_arrow.py`, `_streaming.py`, `_config.py`, `_secrets.py`.

## Contracts & Edge Cases

Look for these patterns from root R1 to R5[^root-spec]:

- `isinstance`, `hasattr`, 3-argument `getattr`, `callable`, and `inspect.isawaitable` on values our code produces or our stubs declare.
- `except Exception` or `suppress(Exception)` around our own code that is not cleanup, a user-callback boundary, or a fail-closed auth path.
- Verbatim or near-verbatim copies, including sync and async twins with identical non-I/O bodies.
- Symbols with no production caller, proven with `git grep -n -F` plus `__all__`, docs, and dynamic-dispatch checks.
- `Any` or `cast()` on our own types.

The chapter keep list in `spec.md` section 2 limits every cut. Each cut is `equivalent` or `behavior_change`, internal. A public change found here stops the cut; report it as a new register row.

- Keep `except BaseException` rollback-and-reraise blocks in `_files.py` (keep list).
- `_config.py` validates user configuration; keep checks on config fields.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Storage suites | Listed tests | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_arrow_and_streaming.py src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_multicloud_storage.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- Every listed file is read and either changed or recorded as clean in the commit message.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^storage-files]: `src/py/vertebra/storage/_files.py` — Storage file handles.
