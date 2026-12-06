---
type: Task
id: "ch03-data-plane:t17"
chapter_id: ch03-data-plane
title: "Audit and cut the Advanced Alchemy extension"
description: "Audit alchemy/{storage,cache,plugin}.py bodies for R1-R5 patterns, keeping guarded optional imports and casts on third-party types."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/alchemy/storage.py"
  - "src/py/vertebra/extensions/alchemy/cache.py"
  - "src/py/vertebra/extensions/alchemy/plugin.py"
  - "src/py/vertebra/extensions/alchemy/__init__.py"
files:
  - src/py/vertebra/extensions/alchemy/storage.py
  - src/py/vertebra/extensions/alchemy/cache.py
  - src/py/vertebra/extensions/alchemy/plugin.py
tests:
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
estimated_loc: 150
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
  - id: alchemy-plugin
    resource: src/py/vertebra/extensions/alchemy/plugin.py
    title: "Advanced Alchemy plugin"
tags:
  - alchemy
  - audit
---

# Audit and cut the Advanced Alchemy extension

## Objective & Scope Boundary

The scout outlined these files but did not read their bodies[^scout]. Read them and cut what R1 to R5 cover. `extensions/alchemy/broker.py` belongs to `t01` and `t26`.

## Bounded Read Manifest

- `extensions/alchemy/storage.py`, `cache.py`, `plugin.py`[^alchemy-plugin], and `__init__.py` exports.

## Contracts & Edge Cases

Look for these patterns from root R1 to R5[^root-spec]:

- `isinstance`, `hasattr`, 3-argument `getattr`, `callable`, and `inspect.isawaitable` on values our code produces or our stubs declare.
- `except Exception` or `suppress(Exception)` around our own code that is not cleanup, a user-callback boundary, or a fail-closed auth path.
- Verbatim or near-verbatim copies, including sync and async twins with identical non-I/O bodies.
- Symbols with no production caller, proven with `git grep -n -F` plus `__all__`, docs, and dynamic-dispatch checks.
- `Any` or `cast()` on our own types.

The chapter keep list in `spec.md` section 2 limits every cut. Each cut is `equivalent` or `behavior_change`, internal. A public change found here stops the cut; report it as a new register row.

- Keep guarded imports and casts on optional `advanced_alchemy` types in `plugin.py` and `cache.py` (keep list).
- `test_drop_in_names_and_generics.py` pins the public alchemy names; keep every one.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Alchemy suites | Listed tests | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_alchemy_cache_backend.py src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/extensions/test_data_storage_integrations.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- Every listed file is read and either changed or recorded as clean in the commit message.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^alchemy-plugin]: `src/py/vertebra/extensions/alchemy/plugin.py` — Advanced Alchemy plugin.
